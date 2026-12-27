use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};

use crate::error::{Error, Result};
use crate::io::{Message, Reader};
use crate::payload::Payload;

/// Asks a source whether it holds events that no reader of it can deliver yet.
///
/// A backend implements it when its reader can be held up by something outside the
/// reader, such as a transaction that stays open. A backend whose reader delivers
/// whatever is stored has nothing to report and ships no probe.
pub trait StallProbe: Clone + Send + Sync + 'static {
    /// `None` when every stored event is deliverable.
    fn blockage(&self) -> impl Future<Output = Result<Option<Blockage>>> + Send;
}

/// Events a source holds back, and what holds them.
///
/// Two blockages with the same `cause` are the same blockage seen twice. A source
/// under load holds events back for an instant all the time, each time for another
/// cause, so only a cause that persists is a stall.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blockage {
    cause: String,
    held_back: u64,
}

impl Blockage {
    pub fn new(cause: impl Into<String>, held_back: u64) -> Self {
        Self {
            cause: cause.into(),
            held_back,
        }
    }

    pub fn cause(&self) -> &str {
        &self.cause
    }

    pub fn held_back(&self) -> u64 {
        self.held_back
    }
}

/// Shares one probe between the streams that watch the same source: a caller gets
/// the last answer when it is younger than `max_age`, and otherwise asks the inner
/// probe while the others wait for that answer. A failed probe is not kept.
///
/// Clone it into every [`StallDetectorReader`] over the source, so that many open
/// streams cost one query per `max_age` instead of one each.
#[derive(Clone)]
pub struct CachedStallProbe<B> {
    inner: B,
    max_age: Duration,
    last: Arc<Mutex<Option<Answer>>>,
}

struct Answer {
    asked_at: Instant,
    blockage: Option<Blockage>,
}

impl<B> CachedStallProbe<B> {
    pub fn new(inner: B, max_age: Duration) -> Self {
        Self {
            inner,
            max_age,
            last: Arc::new(Mutex::new(None)),
        }
    }
}

impl<B: StallProbe> StallProbe for CachedStallProbe<B> {
    async fn blockage(&self) -> Result<Option<Blockage>> {
        let mut last = self.last.lock().await;
        if let Some(answer) = last.as_ref()
            && answer.asked_at.elapsed() < self.max_age
        {
            return Ok(answer.blockage.clone());
        }
        let blockage = self.inner.blockage().await?;
        *last = Some(Answer {
            asked_at: Instant::now(),
            blockage: blockage.clone(),
        });
        Ok(blockage)
    }
}

/// A blockage that outlasted [`StallDetectorConfig::threshold`] while the stream
/// delivered nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stall {
    blockage: Blockage,
    blocked_for: Duration,
}

impl Stall {
    pub fn cause(&self) -> &str {
        self.blockage.cause()
    }

    /// The events held back at the last check.
    pub fn held_back(&self) -> u64 {
        self.blockage.held_back()
    }

    /// How long the detector has seen this blockage.
    pub fn blocked_for(&self) -> Duration {
        self.blocked_for
    }
}

/// What to do about a stall. Every method defaults to doing nothing.
pub trait StallHooks: Send + Sync + 'static {
    /// Called at every check while the stall lasts.
    fn on_stall(&self, _stall: &Stall) {}
    /// Called once when a reported stall ends: the stream delivered an event, or the
    /// blockage is gone.
    fn on_recover(&self, _stall: &Stall) {}
    fn on_probe_error(&self, _error: &Error) {}
}

/// Reports stalls through `tracing`: a warning while one lasts, a line when it ends.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogStallHooks;

impl StallHooks for LogStallHooks {
    fn on_stall(&self, stall: &Stall) {
        tracing::warn!(
            cause = stall.cause(),
            held_back = stall.held_back(),
            blocked_for_ms = stall.blocked_for().as_millis() as u64,
            "reader stalled: stored events cannot be delivered"
        );
    }

    fn on_recover(&self, stall: &Stall) {
        tracing::info!(
            cause = stall.cause(),
            blocked_for_ms = stall.blocked_for().as_millis() as u64,
            "reader recovered from a stall"
        );
    }

    fn on_probe_error(&self, error: &Error) {
        tracing::warn!("stall probe failed: {error}");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StallDetectorConfig {
    check_every: Duration,
    threshold: Duration,
}

impl StallDetectorConfig {
    /// `check_every` is how often the source is probed while a stream is open;
    /// `threshold` is how long one blockage must last, with nothing delivered, to be
    /// reported.
    pub fn new(check_every: Duration, threshold: Duration) -> Result<Self> {
        if check_every.is_zero() {
            return Err(Error::Config(
                "stall detector check_every must be greater than zero".to_owned(),
            ));
        }
        Ok(Self {
            check_every,
            threshold,
        })
    }

    pub fn check_every(&self) -> Duration {
        self.check_every
    }

    pub fn threshold(&self) -> Duration {
        self.threshold
    }
}

impl Default for StallDetectorConfig {
    fn default() -> Self {
        Self {
            check_every: Duration::from_secs(10),
            threshold: Duration::from_secs(30),
        }
    }
}

/// Watches the source of `R` while a stream is open and reports a stall: stored
/// events that stay undeliverable for the same cause while the stream delivers
/// nothing.
///
/// It only observes. Messages, ackers and cursors pass through unchanged, and a
/// stall does not end or restart the stream.
pub struct StallDetectorReader<R, B, H = LogStallHooks> {
    inner: R,
    probe: B,
    hooks: Arc<H>,
    config: StallDetectorConfig,
}

impl<R, B> StallDetectorReader<R, B> {
    pub fn new(inner: R, probe: B) -> Self {
        Self::with_config(inner, probe, LogStallHooks, StallDetectorConfig::default())
    }
}

impl<R, B, H> StallDetectorReader<R, B, H> {
    pub fn with_config(inner: R, probe: B, hooks: H, config: StallDetectorConfig) -> Self {
        Self {
            inner,
            probe,
            hooks: Arc::new(hooks),
            config,
        }
    }
}

impl<R, B, H, P> Reader<P> for StallDetectorReader<R, B, H>
where
    R: Reader<P> + Send + Sync + 'static,
    R::Subscription: Send + 'static,
    R::Stream: 'static,
    B: StallProbe,
    H: StallHooks,
    P: Send + 'static,
{
    type Subscription = R::Subscription;
    type Acker = R::Acker;
    type Cursor = R::Cursor;
    type Stream = StallDetectorStream<R, P>;

    async fn read(&self, subscription: Self::Subscription) -> Result<Self::Stream> {
        let inner = self.inner.read(subscription).await?;
        let delivered = Arc::new(AtomicU64::new(0));
        let watch = tokio::spawn(watch(
            self.probe.clone(),
            Arc::clone(&self.hooks),
            self.config,
            Arc::clone(&delivered),
        ));
        Ok(StallDetectorStream {
            inner: Box::pin(inner),
            delivered,
            watch,
            _payload: PhantomData,
        })
    }
}

pub struct StallDetectorStream<R: Reader<P>, P = Payload> {
    inner: Pin<Box<R::Stream>>,
    delivered: Arc<AtomicU64>,
    watch: JoinHandle<()>,
    _payload: PhantomData<fn(P)>,
}

impl<R, P> Stream for StallDetectorStream<R, P>
where
    R: Reader<P>,
{
    type Item = Result<Message<R::Acker, R::Cursor, P>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = self.inner.as_mut().poll_next(cx);
        match &item {
            Poll::Ready(Some(Ok(_))) => {
                self.delivered.fetch_add(1, Ordering::Relaxed);
            }
            Poll::Ready(None) => self.watch.abort(),
            _ => {}
        }
        item
    }
}

impl<R: Reader<P>, P> Drop for StallDetectorStream<R, P> {
    fn drop(&mut self) {
        self.watch.abort();
    }
}

struct Watched {
    blockage: Blockage,
    since: Instant,
    delivered: u64,
    is_reported: bool,
}

impl Watched {
    fn stall(&self) -> Stall {
        Stall {
            blockage: self.blockage.clone(),
            blocked_for: self.since.elapsed(),
        }
    }
}

async fn watch<B, H>(
    probe: B,
    hooks: Arc<H>,
    config: StallDetectorConfig,
    delivered: Arc<AtomicU64>,
) where
    B: StallProbe,
    H: StallHooks,
{
    let mut ticks =
        tokio::time::interval_at(Instant::now() + config.check_every, config.check_every);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut watched: Option<Watched> = None;
    loop {
        ticks.tick().await;
        let blockage = match probe.blockage().await {
            Ok(blockage) => blockage,
            Err(error) => {
                hooks.on_probe_error(&error);
                continue;
            }
        };
        let delivered = delivered.load(Ordering::Relaxed);
        let persisting = match (watched.take(), blockage) {
            (Some(mut seen), Some(blockage))
                if seen.blockage.cause() == blockage.cause() && seen.delivered == delivered =>
            {
                seen.blockage = blockage;
                seen
            }
            (seen, blockage) => {
                if let Some(seen) = seen.filter(|seen| seen.is_reported) {
                    hooks.on_recover(&seen.stall());
                }
                let Some(blockage) = blockage else {
                    continue;
                };
                Watched {
                    blockage,
                    since: Instant::now(),
                    delivered,
                    is_reported: false,
                }
            }
        };
        let persisting = watched.insert(persisting);
        if persisting.since.elapsed() >= config.threshold {
            persisting.is_reported = true;
            hooks.on_stall(&persisting.stall());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::AtomicUsize;

    use futures::StreamExt;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::*;
    use crate::event::Event;
    use crate::io::NoCursor;
    use crate::io::acker::NoopAcker;
    use crate::io::stream::SpawnedStream;

    const PATIENCE: Duration = Duration::from_secs(5);

    type Item = Result<Message<NoopAcker, NoCursor>>;

    struct ChannelReader {
        items: StdMutex<Option<mpsc::Receiver<Item>>>,
    }

    impl Reader for ChannelReader {
        type Subscription = ();
        type Acker = NoopAcker;
        type Cursor = NoCursor;
        type Stream = SpawnedStream<NoopAcker, NoCursor>;

        async fn read(&self, _: ()) -> Result<Self::Stream> {
            let items = self.items.lock().unwrap().take().expect("read once");
            Ok(SpawnedStream::from_receiver(items))
        }
    }

    #[derive(Clone, Default)]
    struct ScriptedProbe {
        blockage: Arc<StdMutex<Option<Blockage>>>,
        is_failing: Arc<StdMutex<bool>>,
        asked: Arc<AtomicUsize>,
    }

    impl ScriptedProbe {
        fn set(&self, blockage: Option<Blockage>) {
            *self.blockage.lock().unwrap() = blockage;
        }
    }

    impl StallProbe for ScriptedProbe {
        async fn blockage(&self) -> Result<Option<Blockage>> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            if *self.is_failing.lock().unwrap() {
                return Err(Error::Store("probe down".to_owned()));
            }
            Ok(self.blockage.lock().unwrap().clone())
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Report {
        Stall(String, u64),
        Recover(String),
        ProbeError,
    }

    struct Reports(mpsc::UnboundedSender<Report>);

    impl StallHooks for Reports {
        fn on_stall(&self, stall: &Stall) {
            let _ = self
                .0
                .send(Report::Stall(stall.cause().to_owned(), stall.held_back()));
        }

        fn on_recover(&self, stall: &Stall) {
            let _ = self.0.send(Report::Recover(stall.cause().to_owned()));
        }

        fn on_probe_error(&self, _: &Error) {
            let _ = self.0.send(Report::ProbeError);
        }
    }

    struct Fixture {
        items: mpsc::Sender<Item>,
        probe: ScriptedProbe,
        reports: mpsc::UnboundedReceiver<Report>,
        stream: StallDetectorStream<ChannelReader>,
    }

    impl Fixture {
        async fn report(&mut self) -> Report {
            timeout(PATIENCE, self.reports.recv())
                .await
                .expect("a report in time")
                .expect("the detector is running")
        }

        async fn assert_no_report_for(&mut self, quiet: Duration) {
            assert!(timeout(quiet, self.reports.recv()).await.is_err());
        }

        async fn deliver(&mut self) {
            let event = Event::create(
                "org",
                "/x",
                "thing.happened",
                "k",
                Payload::from_string("p"),
            )
            .unwrap();
            self.items
                .send(Ok(Message::new(event, NoopAcker, NoCursor)))
                .await
                .unwrap();
            timeout(PATIENCE, self.stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }

    async fn fixture(threshold: Duration) -> Fixture {
        let (items, receiver) = mpsc::channel(8);
        let (sender, reports) = mpsc::unbounded_channel();
        let probe = ScriptedProbe::default();
        let reader = StallDetectorReader::with_config(
            ChannelReader {
                items: StdMutex::new(Some(receiver)),
            },
            probe.clone(),
            Reports(sender),
            StallDetectorConfig::new(Duration::from_millis(10), threshold).unwrap(),
        );
        let stream = reader.read(()).await.unwrap();
        Fixture {
            items,
            probe,
            reports,
            stream,
        }
    }

    #[tokio::test]
    async fn a_blockage_that_outlasts_the_threshold_is_reported_until_it_ends() {
        let mut fixture = fixture(Duration::from_millis(40)).await;
        let started = Instant::now();
        fixture.probe.set(Some(Blockage::new("horizon 7", 3)));

        assert_eq!(
            fixture.report().await,
            Report::Stall("horizon 7".to_owned(), 3)
        );
        assert!(started.elapsed() >= Duration::from_millis(40));
        assert_eq!(
            fixture.report().await,
            Report::Stall("horizon 7".to_owned(), 3)
        );

        fixture.probe.set(None);

        loop {
            match fixture.report().await {
                Report::Stall(..) => continue,
                report => break assert_eq!(report, Report::Recover("horizon 7".to_owned())),
            }
        }
        fixture
            .assert_no_report_for(Duration::from_millis(60))
            .await;
    }

    #[tokio::test]
    async fn a_cause_that_keeps_changing_is_not_a_stall() {
        let mut fixture = fixture(Duration::from_millis(40)).await;
        let probe = fixture.probe.clone();
        let churn = tokio::spawn(async move {
            for horizon in 0..1_000u64 {
                probe.set(Some(Blockage::new(format!("horizon {horizon}"), 1)));
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });

        fixture
            .assert_no_report_for(Duration::from_millis(200))
            .await;
        churn.abort();
    }

    #[tokio::test]
    async fn a_delivery_starts_the_threshold_again_and_ends_a_reported_stall() {
        let mut fixture = fixture(Duration::from_millis(40)).await;
        fixture.probe.set(Some(Blockage::new("horizon 7", 1)));
        assert_eq!(
            fixture.report().await,
            Report::Stall("horizon 7".to_owned(), 1)
        );

        fixture.deliver().await;

        let delivered_at = Instant::now();
        loop {
            match fixture.report().await {
                Report::Stall(..) => continue,
                report => break assert_eq!(report, Report::Recover("horizon 7".to_owned())),
            }
        }
        assert_eq!(
            fixture.report().await,
            Report::Stall("horizon 7".to_owned(), 1)
        );
        assert!(delivered_at.elapsed() >= Duration::from_millis(40));
    }

    #[tokio::test]
    async fn a_failing_probe_is_reported_and_does_not_end_the_stream() {
        let mut fixture = fixture(Duration::from_millis(40)).await;
        *fixture.probe.is_failing.lock().unwrap() = true;

        assert_eq!(fixture.report().await, Report::ProbeError);
        fixture.deliver().await;
    }

    #[tokio::test]
    async fn the_detector_stops_with_the_stream() {
        let Fixture {
            probe,
            mut reports,
            stream,
            ..
        } = fixture(Duration::ZERO).await;
        probe.set(Some(Blockage::new("horizon 7", 1)));
        timeout(PATIENCE, reports.recv()).await.unwrap().unwrap();

        drop(stream);

        let closed = timeout(PATIENCE, async { while reports.recv().await.is_some() {} }).await;
        assert!(closed.is_ok(), "the detector kept running after the stream");
    }

    #[tokio::test]
    async fn a_cached_probe_asks_once_for_every_clone_until_the_answer_is_old() {
        let probe = ScriptedProbe::default();
        probe.set(Some(Blockage::new("horizon 7", 1)));
        let cached = CachedStallProbe::new(probe.clone(), Duration::from_millis(50));
        let other = cached.clone();

        let (first, second) = tokio::join!(cached.blockage(), other.blockage());
        assert_eq!(first.unwrap(), Some(Blockage::new("horizon 7", 1)));
        assert_eq!(second.unwrap(), Some(Blockage::new("horizon 7", 1)));
        assert_eq!(probe.asked.load(Ordering::Relaxed), 1);

        probe.set(None);
        tokio::time::sleep(Duration::from_millis(60)).await;

        assert_eq!(other.blockage().await.unwrap(), None);
        assert_eq!(probe.asked.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_cached_probe_does_not_keep_a_failure() {
        let probe = ScriptedProbe::default();
        let cached = CachedStallProbe::new(probe.clone(), Duration::from_secs(60));
        *probe.is_failing.lock().unwrap() = true;
        assert!(cached.blockage().await.is_err());

        *probe.is_failing.lock().unwrap() = false;

        assert_eq!(cached.blockage().await.unwrap(), None);
        assert_eq!(probe.asked.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_zero_check_interval_is_rejected() {
        let error = StallDetectorConfig::new(Duration::ZERO, Duration::from_secs(1)).unwrap_err();
        assert!(matches!(error, Error::Config(_)));
    }
}
