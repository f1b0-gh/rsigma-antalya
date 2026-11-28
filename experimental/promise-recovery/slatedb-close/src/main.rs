//! Witness for the SlateDB writer-cleanup error exposed only through its log.
#![forbid(unsafe_code)]
use log::{LevelFilter, Log, Metadata, Record};
use slatedb::{
    config::{CloseOptions, FlushType},
    object_store::memory::InMemory,
    Db,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use slatedb::wal::{
    WalError, WalFlushResult, WalIterator, WalObserver, WalRows, WalStatus, WalStatusListener,
    WalWriter, WriterInit, WriterInitResult, WriterManifest,
};

struct EmptyReplay;
#[async_trait::async_trait]
impl WalIterator for EmptyReplay {
    async fn next(&mut self) -> Result<Option<WalRows>, WalError> {
        Ok(None)
    }
}
struct InjectClose(Arc<AtomicUsize>);
#[async_trait::async_trait]
impl WriterInit for InjectClose {
    async fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult, WalError> {
        Ok(WriterInitResult {
            replay_iterator: Box::new(EmptyReplay),
            wal_writer: Box::new(Writer {
                called: self.0.clone(),
                status: WalStatus {
                    estimated_bytes: 0,
                    last_flushed_wal_id: manifest.replay_after_wal_id(),
                    last_flushed_seq: None,
                    buffered_wal_entries_count: 0,
                    closed_reason: None,
                },
            }),
        })
    }
}
struct Writer {
    called: Arc<AtomicUsize>,
    status: WalStatus,
}
struct Observer(WalStatus);
impl WalObserver for Observer {
    fn status(&self) -> Result<WalStatus, WalStatus> {
        Ok(self.0.clone())
    }
    fn subscribe(&self, _: WalStatusListener) -> Result<(), WalError> {
        Ok(())
    }
}
#[async_trait::async_trait]
impl WalWriter for Writer {
    async fn append(&mut self, _: &[slatedb::RowEntry]) -> Result<(), WalError> {
        Err(WalError::Closed)
    }
    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        Ok(WalFlushResult {
            wal_id: self.status.last_flushed_wal_id,
            completion: Box::pin(async { Ok(()) }),
        })
    }
    fn observer(&self) -> Box<dyn WalObserver> {
        Box::new(Observer(self.status.clone()))
    }
    fn status(&self) -> Result<WalStatus, WalStatus> {
        Ok(self.status.clone())
    }
    async fn close(&mut self) -> Result<(), WalError> {
        self.called.fetch_add(1, Ordering::SeqCst);
        Err(WalError::Fenced)
    }
}
struct Diagnostic(AtomicUsize);
static DIAGNOSTIC: Diagnostic = Diagnostic(AtomicUsize::new(0));

impl Log for Diagnostic {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &Record<'_>) {
        let message = record.args().to_string();
        if message.contains("background task failed to clean up on shutdown")
            && message.contains("[name=writer, error=Fenced,")
        {
            self.0.fetch_add(1, Ordering::SeqCst);
            println!("{message}");
        }
    }
    fn flush(&self) {}
}

#[derive(Debug, thiserror::Error)]
enum ProbeError {
    #[error("could not install the diagnostic logger")]
    Logger(#[from] log::SetLoggerError),
    #[error("SlateDB operation failed")]
    Provider(#[from] slatedb::Error),
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), ProbeError> {
    log::set_logger(&DIAGNOSTIC)?;
    log::set_max_level(LevelFilter::Warn);
    let calls = Arc::new(AtomicUsize::new(0));
    let db = Db::builder("cleanup-fault", Arc::new(InMemory::new()))
        .with_wal_writer(Box::new(InjectClose(calls.clone())))
        .build()
        .await?;
    let close = db
        .close_with_options(CloseOptions::default().with_flush_type(Some(FlushType::Wal)))
        .await;
    let faults = DIAGNOSTIC.0.load(Ordering::SeqCst);
    let calls = calls.load(Ordering::SeqCst);
    check_observation(close, calls, faults)
}

fn check_observation(
    close: Result<(), slatedb::Error>,
    calls: usize,
    faults: usize,
) -> Result<(), ProbeError> {
    println!("writer_close_calls={calls} logged_fenced_cleanup_errors={faults} close={close:?}");
    close?;
    assert_eq!(calls, 1);
    assert_eq!(faults, 1, "expected one logged writer cleanup failure");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_logger_registration_returns_an_error() -> Result<(), log::SetLoggerError> {
        log::set_logger(&DIAGNOSTIC)?;
        assert!(matches!(main(), Err(ProbeError::Logger(_))));
        Ok(())
    }

    #[test]
    fn public_close_error_precedes_unobserved_writer_and_log_counts() {
        let error = slatedb::Error::unavailable("injected close failure".into());
        let outcome = check_observation(Err(error), 0, 0);
        assert!(
            matches!(outcome, Err(ProbeError::Provider(cause)) if cause.kind() == slatedb::ErrorKind::Unavailable)
        );
    }

    #[test]
    fn diagnostic_counts_only_the_writer_with_a_fenced_error() {
        let diagnostic = Diagnostic(AtomicUsize::new(0));
        for message in [
            "background task failed to clean up on shutdown [name=compactor, error=Fenced, panic=None]",
            "background task failed to clean up on shutdown [name=writer, error=Closed, panic=Fenced]",
        ] {
            diagnostic.log(&Record::builder().args(format_args!("{message}")).build());
        }
        assert_eq!(diagnostic.0.load(Ordering::SeqCst), 0);
        let writer = "background task failed to clean up on shutdown [name=writer, error=Fenced, panic=None]";
        diagnostic.log(&Record::builder().args(format_args!("{writer}")).build());
        assert_eq!(diagnostic.0.load(Ordering::SeqCst), 1);
    }
}
