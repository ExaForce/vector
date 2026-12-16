use std::{
    collections::HashMap,
    future::ready,
    num::NonZeroUsize,
    panic,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use aws_sdk_s3::{Client as S3Client, operation::get_object::GetObjectError};
use aws_sdk_sqs::{
    Client as SqsClient,
    operation::{
        change_message_visibility_batch::ChangeMessageVisibilityBatchError,
        delete_message_batch::{DeleteMessageBatchError, DeleteMessageBatchOutput},
        receive_message::ReceiveMessageError,
        send_message_batch::{SendMessageBatchError, SendMessageBatchOutput},
    },
    types::{
        ChangeMessageVisibilityBatchRequestEntry, DeleteMessageBatchRequestEntry, Message,
        SendMessageBatchRequestEntry,
    },
};
use aws_smithy_runtime_api::client::{orchestrator::HttpResponse, result::SdkError};
use aws_types::region::Region;
use bytes::Bytes;
use chrono::{DateTime, TimeZone, Utc};
use futures::{FutureExt, Stream, StreamExt, TryFutureExt};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_with::serde_as;
use smallvec::SmallVec;
use snafu::{ResultExt, Snafu};
use tokio::{pin, select};
use tokio_util::codec::FramedRead;
use tracing::Instrument;
use vector_lib::{
    codecs::decoding::FramingError,
    config::{LegacyKey, LogNamespace, log_schema},
    configurable::configurable_component,
    event::MaybeAsLogMut,
    internal_event::{
        ByteSize, BytesReceived, CountByteSize, InternalEventHandle as _, Protocol, Registered,
    },
    lookup::{OwnedValuePath, PathPrefix, metadata_path, path},
    source_sender::SendError,
};

use crate::{
    SourceSender,
    aws::AwsTimeout,
    codecs::Decoder,
    common::backoff::ExponentialBackoff,
    config::{SourceAcknowledgementsConfig, SourceContext},
    event::{BatchNotifier, BatchStatus, EstimatedJsonEncodedSizeOf, Event, LogEvent},
    internal_events::{
        EventsReceived, S3ObjectProcessingFailed, S3ObjectProcessingSucceeded,
        SqsMessageDeleteBatchError, SqsMessageDeletePartialError, SqsMessageDeleteSucceeded,
        SqsMessageProcessingError, SqsMessageProcessingSucceeded, SqsMessageReceiveError,
        SqsMessageReceiveSucceeded, SqsMessageSendBatchError, SqsMessageSentPartialError,
        SqsMessageSentSucceeded, SqsMessageVisibilityExtendBatchError,
        SqsMessageVisibilityExtendPartialError, SqsS3EventRecordInvalidEventIgnored,
        StreamClosedError,
    },
    line_agg::{self, LineAgg},
    shutdown::ShutdownSignal,
    sources::aws_s3::AwsS3Config,
    tls::TlsConfig,
};

static SUPPORTED_S3_EVENT_VERSION: LazyLock<semver::VersionReq> =
    LazyLock::new(|| semver::VersionReq::parse("~2").unwrap());

// EventBridge versions `detail` independently of native notifications; currently 1.x.
static SUPPORTED_EVENTBRIDGE_S3_EVENT_VERSION: LazyLock<semver::VersionReq> =
    LazyLock::new(|| semver::VersionReq::parse("~1").unwrap());

/// Configuration for deferring events based on their age.
#[serde_as]
#[configurable_component]
#[derive(Clone, Debug, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct DeferredConfig {
    /// The URL of the queue to forward events to when they are older than `max_age_secs`.
    #[configurable(metadata(
        docs::examples = "https://sqs.us-east-2.amazonaws.com/123456789012/MyQueue"
    ))]
    #[configurable(validation(format = "uri"))]
    pub(super) queue_url: String,

    /// Event must have been emitted within the last `max_age_secs` seconds to be processed.
    ///
    /// If the event is older, it is forwarded to the `queue_url` for later processing.
    #[configurable(metadata(docs::type_unit = "seconds"))]
    #[configurable(metadata(docs::examples = 3600))]
    pub(super) max_age_secs: u64,
}

/// SQS configuration options.
//
// TODO: It seems awfully likely that we could re-use the existing configuration type for the `aws_sqs` source in some
// way, given the near 100% overlap in configurable values.
#[serde_as]
#[configurable_component]
#[derive(Clone, Debug, Derivative)]
#[derivative(Default)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    /// The URL of the SQS queue to poll for bucket notifications.
    #[configurable(metadata(
        docs::examples = "https://sqs.us-east-2.amazonaws.com/123456789012/MyQueue"
    ))]
    #[configurable(validation(format = "uri"))]
    pub(super) queue_url: String,

    /// How long to wait while polling the queue for new messages, in seconds.
    ///
    /// Generally, this should not be changed unless instructed to do so, as if messages are available,
    /// they are always consumed, regardless of the value of `poll_secs`.
    // NOTE: We restrict this to u32 for safe conversion to i32 later.
    // NOTE: This value isn't used as a `Duration` downstream, so we don't bother using `serde_with`
    #[serde(default = "default_poll_secs")]
    #[derivative(Default(value = "default_poll_secs()"))]
    #[configurable(metadata(docs::type_unit = "seconds"))]
    pub(super) poll_secs: u32,

    /// The visibility timeout to use for messages, in seconds.
    ///
    /// This controls how long a message is left unavailable after it is received. If a message is received, and
    /// takes longer than `visibility_timeout_secs` to process and delete the message from the queue, it is made available again for another consumer.
    ///
    /// This can happen if there is an issue between consuming a message and deleting it.
    // NOTE: We restrict this to u32 for safe conversion to i32 later.
    // NOTE: This value isn't used as a `Duration` downstream, so we don't bother using `serde_with`
    #[serde(default = "default_visibility_timeout_secs")]
    #[derivative(Default(value = "default_visibility_timeout_secs()"))]
    #[configurable(metadata(docs::type_unit = "seconds"))]
    #[configurable(metadata(docs::human_name = "Visibility Timeout"))]
    pub(super) visibility_timeout_secs: u32,

    /// Whether to extend the visibility timeout of messages while they are processed.
    ///
    /// When enabled, a poller extends the visibility timeout of the messages it holds by
    /// `visibility_timeout_secs` each time half of that time has passed. A message then goes back
    /// on the queue only if its processing fails or Vector stops. Use this when one message can
    /// take longer than `visibility_timeout_secs`, for example a notification that lists many
    /// objects. The credentials need the `sqs:ChangeMessageVisibility` permission. SQS limits the
    /// total visibility timeout of a message to 12 hours from its receipt.
    #[serde(default)]
    pub(super) extend_visibility_timeout: bool,

    /// Whether to delete the message once it is processed.
    ///
    /// It can be useful to set this to `false` for debugging or during the initial setup.
    #[serde(default = "default_true")]
    #[derivative(Default(value = "default_true()"))]
    pub(super) delete_message: bool,

    /// Whether to delete non-retryable messages.
    ///
    /// If a message is rejected by the sink and not retryable, it is deleted from the queue.
    #[serde(default = "default_true")]
    #[derivative(Default(value = "default_true()"))]
    pub(super) delete_failed_message: bool,

    /// Number of concurrent tasks to create for polling the queue for messages.
    ///
    /// Defaults to the number of available CPUs on the system.
    ///
    /// Should not typically need to be changed, but it can sometimes be beneficial to raise this
    /// value when there is a high rate of messages being pushed into the queue and the objects
    /// being fetched are small. In these cases, system resources may not be fully utilized without
    /// fetching more messages per second, as the SQS message consumption rate affects the S3 object
    /// retrieval rate.
    #[configurable(metadata(docs::type_unit = "tasks"))]
    #[configurable(metadata(docs::examples = 5))]
    pub(super) client_concurrency: Option<NonZeroUsize>,

    /// Maximum number of messages to poll from SQS in a batch
    ///
    /// Defaults to 10
    ///
    /// Should be set to a smaller value when the files are large to help prevent the ingestion of
    /// one file from causing the other files to exceed the visibility_timeout. Valid values are 1 - 10
    // NOTE: We restrict this to u32 for safe conversion to i32 later.
    #[serde(default = "default_max_number_of_messages")]
    #[derivative(Default(value = "default_max_number_of_messages()"))]
    #[configurable(metadata(docs::human_name = "Max Messages"))]
    #[configurable(metadata(docs::examples = 1))]
    pub(super) max_number_of_messages: u32,

    /// Number of objects from one SQS message that each poller reads at the same time.
    ///
    /// Some notifications list many objects, for example a CrowdStrike FDR batch notification.
    /// With the default of 1, a poller reads them one after another. Up to `client_concurrency`
    /// times this value objects are in flight, so memory use grows with it. The message is deleted
    /// only after every object is delivered.
    #[serde(default = "default_object_concurrency_per_message")]
    #[derivative(Default(value = "default_object_concurrency_per_message()"))]
    #[configurable(metadata(docs::type_unit = "objects"))]
    #[configurable(metadata(docs::examples = 8))]
    pub(super) object_concurrency_per_message: NonZeroUsize,

    #[configurable(derived)]
    #[serde(default)]
    #[derivative(Default)]
    pub(super) tls_options: Option<TlsConfig>,

    // Client timeout configuration for SQS operations. Take care when configuring these settings
    // to allow enough time for the polling interval configured in `poll_secs`.
    #[configurable(derived)]
    #[derivative(Default)]
    #[serde(default)]
    #[serde(flatten)]
    pub(super) timeout: Option<AwsTimeout>,

    /// Configuration for deferring events to another queue based on their age.
    #[configurable(derived)]
    pub(super) deferred: Option<DeferredConfig>,
}

const fn default_poll_secs() -> u32 {
    15
}

const fn default_visibility_timeout_secs() -> u32 {
    300
}

const fn default_max_number_of_messages() -> u32 {
    10
}

const fn default_object_concurrency_per_message() -> NonZeroUsize {
    NonZeroUsize::MIN
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Snafu)]
pub(super) enum IngestorNewError {
    #[snafu(display("Invalid value for max_number_of_messages {}", messages))]
    InvalidNumberOfMessages { messages: u32 },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Snafu)]
pub enum ProcessingError {
    #[snafu(display(
        "Could not parse SQS message with id {} as S3 notification: {} (body_len={}, was_sns_unwrapped={}, body_sample={:?})",
        message_id,
        source,
        body_len,
        was_sns_unwrapped,
        body_sample
    ))]
    InvalidSqsMessage {
        source: serde_json::Error,
        message_id: String,
        body_sample: String,
        body_len: usize,
        was_sns_unwrapped: bool,
    },
    #[snafu(display("Failed to fetch s3://{}/{}: {}", bucket, key, source))]
    GetObject {
        source: SdkError<GetObjectError, HttpResponse>,
        bucket: String,
        key: String,
    },
    #[snafu(display("Failed to read all of s3://{}/{}: {}", bucket, key, source))]
    ReadObject {
        source: Box<dyn FramingError>,
        bucket: String,
        key: String,
    },
    #[snafu(display("Failed to flush all of s3://{}/{}: {}", bucket, key, source))]
    PipelineSend {
        source: vector_lib::source_sender::SendError,
        bucket: String,
        key: String,
    },
    #[snafu(display(
        "Object notification for s3://{}/{} is a bucket in another region: {}",
        bucket,
        key,
        region
    ))]
    WrongRegion {
        region: String,
        bucket: String,
        key: String,
    },
    #[snafu(display("Unsupported S3 event version: {}.", version,))]
    UnsupportedS3EventVersion { version: semver::Version },
    #[snafu(display(
        "Sink reported an error sending events for an s3 object in region {}: s3://{}/{}",
        region,
        bucket,
        key
    ))]
    ErrorAcknowledgement {
        region: String,
        bucket: String,
        key: String,
    },
    #[snafu(display(
        "File s3://{}/{} too old.  Forwarded to deferred queue {}",
        bucket,
        key,
        deferred_queue
    ))]
    FileTooOld {
        bucket: String,
        key: String,
        deferred_queue: String,
    },
}

pub struct State {
    region: Region,

    s3_client: S3Client,
    sqs_client: SqsClient,

    multiline: Option<line_agg::Config>,
    compression: super::Compression,

    queue_url: String,
    poll_secs: i32,
    max_number_of_messages: i32,
    client_concurrency: usize,
    object_concurrency_per_message: usize,
    visibility_timeout_secs: i32,
    extend_visibility_timeout: bool,
    delete_message: bool,
    delete_failed_message: bool,
    decoder: Decoder,
    first_frame_field: Option<OwnedValuePath>,

    deferred: Option<DeferredConfig>,
}

pub(super) struct Ingestor {
    state: Arc<State>,
}

impl Ingestor {
    pub(super) async fn new(
        region: Region,
        sqs_client: SqsClient,
        s3_client: S3Client,
        config: Config,
        compression: super::Compression,
        multiline: Option<line_agg::Config>,
        decoder: Decoder,
        first_frame_field: Option<OwnedValuePath>,
    ) -> Result<Ingestor, IngestorNewError> {
        if config.max_number_of_messages < 1 || config.max_number_of_messages > 10 {
            return Err(IngestorNewError::InvalidNumberOfMessages {
                messages: config.max_number_of_messages,
            });
        }
        let state = Arc::new(State {
            region,

            s3_client,
            sqs_client,

            compression,
            multiline,

            queue_url: config.queue_url,
            poll_secs: config.poll_secs as i32,
            max_number_of_messages: config.max_number_of_messages as i32,
            client_concurrency: config
                .client_concurrency
                .map(|n| n.get())
                .unwrap_or_else(crate::num_threads),
            object_concurrency_per_message: config.object_concurrency_per_message.get(),
            visibility_timeout_secs: config.visibility_timeout_secs as i32,
            extend_visibility_timeout: config.extend_visibility_timeout,
            delete_message: config.delete_message,
            delete_failed_message: config.delete_failed_message,
            decoder,
            first_frame_field,

            deferred: config.deferred,
        });

        Ok(Ingestor { state })
    }

    pub(super) async fn run(
        self,
        cx: SourceContext,
        acknowledgements: SourceAcknowledgementsConfig,
        log_namespace: LogNamespace,
    ) -> Result<(), ()> {
        let acknowledgements = cx.do_acknowledgements(acknowledgements);
        let mut handles = Vec::new();
        for _ in 0..self.state.client_concurrency {
            let process = IngestorProcess::new(
                Arc::clone(&self.state),
                cx.out.clone(),
                cx.shutdown.clone(),
                log_namespace,
                acknowledgements,
            );
            let fut = process.run();
            let handle = tokio::spawn(fut.in_current_span());
            handles.push(handle);
        }

        // Wait for all of the processes to finish.  If any one of them panics, we resume
        // that panic here to properly shutdown Vector.
        for handle in handles.drain(..) {
            if let Err(e) = handle.await
                && e.is_panic()
            {
                panic::resume_unwind(e.into_panic());
            }
        }

        Ok(())
    }
}

pub struct IngestorProcess {
    state: Arc<State>,
    reader: ObjectReader,
    shutdown: ShutdownSignal,
    log_namespace: LogNamespace,
    backoff: ExponentialBackoff,
}

/// Reads S3 objects into the pipeline. Each concurrent read of an object uses its own clone.
#[derive(Clone)]
struct ObjectReader {
    state: Arc<State>,
    out: SourceSender,
    acknowledgements: bool,
    bytes_received: Registered<BytesReceived>,
    events_received: Registered<EventsReceived>,
}

impl IngestorProcess {
    pub fn new(
        state: Arc<State>,
        out: SourceSender,
        shutdown: ShutdownSignal,
        log_namespace: LogNamespace,
        acknowledgements: bool,
    ) -> Self {
        Self {
            reader: ObjectReader {
                state: Arc::clone(&state),
                out,
                acknowledgements,
                bytes_received: register!(BytesReceived::from(Protocol::HTTP)),
                events_received: register!(EventsReceived),
            },
            state,
            shutdown,
            log_namespace,
            backoff: ExponentialBackoff::default().max_delay(Duration::from_secs(30)),
        }
    }

    async fn run(mut self) {
        let shutdown = self.shutdown.clone().fuse();
        pin!(shutdown);

        // `run_once` watches the shutdown itself, so that it can finish the receive it holds.
        while (&mut shutdown).now_or_never().is_none() {
            match self.run_once().await {
                Ok(()) => {
                    // Reset backoff on successful receive
                    self.backoff.reset();
                }
                Err(_) => {
                    let delay = self.backoff.next().expect("backoff never ends");
                    trace!(
                        delay_ms = delay.as_millis(),
                        "`run_once` failed, will retry after delay.",
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    async fn run_once(&mut self) -> Result<(), ()> {
        let mut shutdown = self.shutdown.clone();
        let received = select! {
            _ = &mut shutdown => return Ok(()),
            received = self.receive_messages() => received,
        };
        let messages = match received {
            Ok(messages) => {
                emit!(SqsMessageReceiveSucceeded {
                    count: messages.len(),
                });
                messages
            }
            Err(err) => {
                emit!(SqsMessageReceiveError { error: &err });
                return Err(());
            }
        };

        let visibility_extender = VisibilityExtender::start(
            &self.state,
            messages
                .iter()
                .filter_map(|message| message.receipt_handle.clone())
                .collect(),
        );

        let mut delete_entries = Vec::new();
        let mut deferred_entries = Vec::new();
        let mut unfinished = Vec::new();
        let mut messages = messages.into_iter();
        for message in messages.by_ref() {
            let receipt_handle = match message.receipt_handle {
                None => {
                    // I don't think this will ever actually happen, but is just an artifact of the
                    // AWS's API predilection for returning nullable values for all response
                    // attributes
                    warn!(message = "Refusing to process message with no receipt_handle.", ?message.message_id);
                    continue;
                }
                Some(ref handle) => handle.to_owned(),
            };

            let message_id = message
                .message_id
                .clone()
                .unwrap_or_else(|| "<unknown>".to_owned());
            // The message wins a tie, so that a message already delivered is deleted.
            let result = select! {
                biased;
                result = self.handle_sqs_message(message.clone()) => result,
                _ = &mut shutdown => {
                    unfinished.push(receipt_handle);
                    unfinished.extend(messages.filter_map(|message| message.receipt_handle));
                    break;
                }
            };
            match result {
                Ok(()) => {
                    emit!(SqsMessageProcessingSucceeded {
                        message_id: &message_id
                    });
                    if self.state.delete_message {
                        trace!(
                            message = "Queued SQS message for deletion.",
                            id = message_id,
                            receipt_handle = receipt_handle,
                        );
                        delete_entries.push(
                            DeleteMessageBatchRequestEntry::builder()
                                .id(message_id.clone())
                                .receipt_handle(receipt_handle)
                                .build()
                                .expect("all required builder params specified"),
                        );
                    }
                }
                Err(err) => {
                    match err {
                        ProcessingError::FileTooOld { .. } => {
                            emit!(SqsMessageProcessingSucceeded {
                                message_id: &message_id
                            });
                            if let Some(deferred) = &self.state.deferred {
                                trace!(
                                    message = "Forwarding message to deferred queue.",
                                    id = message_id,
                                    receipt_handle = receipt_handle,
                                    deferred_queue = deferred.queue_url,
                                );

                                deferred_entries.push(
                                    SendMessageBatchRequestEntry::builder()
                                        .id(message_id.clone())
                                        .message_body(message.body.unwrap_or_default())
                                        .build()
                                        .expect("all required builder params specified"),
                                );
                            }
                            //  maybe delete the message from current queue since we have processed it
                            if self.state.delete_message {
                                trace!(
                                    message = "Queued SQS message for deletion.",
                                    id = message_id,
                                    receipt_handle = receipt_handle,
                                );
                                delete_entries.push(
                                    DeleteMessageBatchRequestEntry::builder()
                                        .id(message_id)
                                        .receipt_handle(receipt_handle)
                                        .build()
                                        .expect("all required builder params specified"),
                                );
                            }
                        }
                        // A body that fails to parse fails identically on every
                        // redelivery, so leaving it queued grows the backlog until
                        // retention expires and starves the messages sharing the queue.
                        ProcessingError::InvalidSqsMessage { .. }
                            if self.state.delete_message
                                && self.state.delete_failed_message =>
                        {
                            emit!(SqsMessageProcessingError {
                                message_id: &message_id,
                                error: &err,
                            });
                            trace!(
                                message = "Queued unparseable SQS message for deletion.",
                                id = message_id,
                                receipt_handle = receipt_handle,
                            );
                            delete_entries.push(
                                DeleteMessageBatchRequestEntry::builder()
                                    .id(message_id)
                                    .receipt_handle(receipt_handle)
                                    .build()
                                    .expect("all required builder params specified"),
                            );
                        }
                        _ => {
                            emit!(SqsMessageProcessingError {
                                message_id: &message_id,
                                error: &err,
                            });
                        }
                    }
                }
            }
        }

        // Stop before the delete and the release, so that an extension does not race with them.
        drop(visibility_extender);

        if !unfinished.is_empty() {
            self.release_messages(&unfinished).await;
        }

        // Should consider removing failed deferrals from the delete_entries
        if !deferred_entries.is_empty() {
            let Some(deferred) = &self.state.deferred else {
                warn!("Deferred queue not configured, but received deferred entries.");
                return Ok(());
            };
            let cloned_entries = deferred_entries.clone();
            match self
                .send_messages(deferred_entries, deferred.queue_url.clone())
                .await
            {
                Ok(result) => {
                    if !result.successful.is_empty() {
                        emit!(SqsMessageSentSucceeded {
                            message_ids: result.successful,
                        })
                    }

                    if !result.failed.is_empty() {
                        emit!(SqsMessageSentPartialError {
                            entries: result.failed
                        })
                    }
                }
                Err(err) => {
                    emit!(SqsMessageSendBatchError {
                        entries: cloned_entries,
                        error: err,
                    });
                }
            }
        }
        if !delete_entries.is_empty() {
            // We need these for a correct error message if the batch fails overall.
            let cloned_entries = delete_entries.clone();
            match self.delete_messages(delete_entries).await {
                Ok(result) => {
                    // Batch deletes can have partial successes/failures, so we have to check
                    // for both cases and emit accordingly.
                    if !result.successful.is_empty() {
                        emit!(SqsMessageDeleteSucceeded {
                            message_ids: result.successful,
                        });
                    }

                    if !result.failed.is_empty() {
                        emit!(SqsMessageDeletePartialError {
                            entries: result.failed
                        });
                    }
                }
                Err(err) => {
                    emit!(SqsMessageDeleteBatchError {
                        entries: cloned_entries,
                        error: err,
                    });
                }
            }
        }
        Ok(())
    }

    async fn handle_sqs_message(&mut self, message: Message) -> Result<(), ProcessingError> {
        const MAX_BODY_SAMPLE: usize = 1024;

        let raw_body = message.body.unwrap_or_default();
        let sqs_body = serde_json::from_str::<SnsNotification>(raw_body.as_ref())
            .map(|notification| notification.message)
            .unwrap_or_else(|_| raw_body.clone());
        let was_sns_unwrapped = sqs_body != raw_body;
        let s3_event: SqsEvent =
            serde_json::from_str(sqs_body.as_ref()).context(InvalidSqsMessageSnafu {
                message_id: message
                    .message_id
                    .clone()
                    .unwrap_or_else(|| "<empty>".to_owned()),
                body_sample: sqs_body.chars().take(MAX_BODY_SAMPLE).collect::<String>(),
                body_len: sqs_body.len(),
                was_sns_unwrapped,
            })?;

        match s3_event {
            SqsEvent::TestEvent(_s3_test_event) => {
                debug!(?message.message_id, message = "Found S3 Test Event.");
                Ok(())
            }
            SqsEvent::Event(s3_event) => self.handle_s3_event(s3_event).await,
            SqsEvent::EventBridge(eb_event) => self.handle_eventbridge_event(eb_event).await,
            SqsEvent::CrowdStrikeFdr(fdr_event) => {
                self.handle_crowdstrike_fdr_event(fdr_event).await
            }
        }
    }

    async fn handle_crowdstrike_fdr_event(
        &mut self,
        fdr_event: CrowdStrikeFdrEvent,
    ) -> Result<(), ProcessingError> {
        let records = fdr_event.into_records(self.state.region.as_ref());
        self.handle_s3_event_records(records).await
    }

    async fn handle_s3_event(&mut self, s3_event: S3Event) -> Result<(), ProcessingError> {
        for record in &s3_event.records {
            let event_version: semver::Version = record.event_version.clone().into();
            if !SUPPORTED_S3_EVENT_VERSION.matches(&event_version) {
                return Err(ProcessingError::UnsupportedS3EventVersion {
                    version: event_version,
                });
            }
        }
        self.handle_s3_event_records(s3_event.records).await
    }

    /// Reads the objects of one message, up to `object_concurrency_per_message` at the same time.
    async fn handle_s3_event_records(
        &mut self,
        records: Vec<S3EventRecord>,
    ) -> Result<(), ProcessingError> {
        let log_namespace = self.log_namespace;
        if records.len() <= 1 || self.state.object_concurrency_per_message == 1 {
            for record in records {
                self.reader
                    .handle_s3_event_record(record, log_namespace)
                    .await?
            }
            return Ok(());
        }

        let reader = self.reader.clone();
        let mut reads = futures::stream::iter(records)
            .map(move |record| {
                let mut reader = reader.clone();
                async move { reader.handle_s3_event_record(record, log_namespace).await }
            })
            .buffer_unordered(self.state.object_concurrency_per_message);
        // Returning on the first error drops the other reads, so the message is not deleted.
        while let Some(result) = reads.next().await {
            result?;
        }
        Ok(())
    }

    async fn handle_eventbridge_event(
        &mut self,
        eb_event: EventBridgeS3Event,
    ) -> Result<(), ProcessingError> {
        let event_version: semver::Version = eb_event.detail.event_version.clone().into();
        if !SUPPORTED_EVENTBRIDGE_S3_EVENT_VERSION.matches(&event_version) {
            return Err(ProcessingError::UnsupportedS3EventVersion {
                version: event_version,
            });
        }
        self.reader
            .handle_s3_event_record(eb_event.into(), self.log_namespace)
            .await
    }
}

impl ObjectReader {
    async fn handle_s3_event_record(
        &mut self,
        s3_event: S3EventRecord,
        log_namespace: LogNamespace,
    ) -> Result<(), ProcessingError> {
        if s3_event.event_name.kind != "ObjectCreated" {
            emit!(SqsS3EventRecordInvalidEventIgnored {
                bucket: &s3_event.s3.bucket.name,
                key: &s3_event.s3.object.key,
                kind: &s3_event.event_name.kind,
                name: &s3_event.event_name.name,
            });
            return Ok(());
        }

        // S3 has to send notifications to a queue in the same region so I don't think this will
        // actually ever be hit unless messages are being forwarded from one queue to another
        if self.state.region.as_ref() != s3_event.aws_region.as_str() {
            return Err(ProcessingError::WrongRegion {
                bucket: s3_event.s3.bucket.name.clone(),
                key: s3_event.s3.object.key.clone(),
                region: s3_event.aws_region,
            });
        }

        if let Some(deferred) = &self.state.deferred {
            let delta = Utc::now() - s3_event.event_time;
            if delta.num_seconds() > deferred.max_age_secs as i64 {
                return Err(ProcessingError::FileTooOld {
                    bucket: s3_event.s3.bucket.name.clone(),
                    key: s3_event.s3.object.key.clone(),
                    deferred_queue: deferred.queue_url.clone(),
                });
            }
        }

        let download_start = Instant::now();

        let object_result = self
            .state
            .s3_client
            .get_object()
            .bucket(s3_event.s3.bucket.name.clone())
            .key(s3_event.s3.object.key.clone())
            .send()
            .await
            .context(GetObjectSnafu {
                bucket: s3_event.s3.bucket.name.clone(),
                key: s3_event.s3.object.key.clone(),
            });

        let object = object_result?;

        debug!(
            message = "Got S3 object from SQS notification.",
            bucket = s3_event.s3.bucket.name,
            key = s3_event.s3.object.key,
        );

        let metadata = object.metadata;

        let timestamp = object.last_modified.map(|ts| {
            Utc.timestamp_opt(ts.secs(), ts.subsec_nanos())
                .single()
                .expect("invalid timestamp")
        });

        let (batch, receiver) = BatchNotifier::maybe_new_with_receiver(self.acknowledgements);
        let object_reader = super::s3_object_decoder(
            self.state.compression,
            &s3_event.s3.object.key,
            object.content_encoding.as_deref(),
            object.content_type.as_deref(),
            object.body,
        )
        .await;

        // Record the read error seen to propagate up later so we avoid ack'ing the SQS
        // message
        //
        // String is used as we cannot clone std::io::Error to take ownership in closure
        //
        // FramedRead likely stops when it gets an i/o error but I found it more clear to
        // show that we `take_while` there hasn't been an error
        //
        // This can result in objects being partially processed before an error, but we
        // prefer duplicate lines over message loss. Future work could include recording
        // the offset of the object that has been read, but this would only be relevant in
        // the case that the same vector instance processes the same message.
        let mut read_error = None;
        let bytes_received = self.bytes_received.clone();
        let events_received = self.events_received.clone();
        let lines: Box<dyn Stream<Item = Bytes> + Send + Unpin> = Box::new(
            FramedRead::new(object_reader, self.state.decoder.framer.clone())
                .map(|res| {
                    res.inspect(|bytes| {
                        bytes_received.emit(ByteSize(bytes.len()));
                    })
                    .map_err(|err| {
                        read_error = Some(err);
                    })
                    .ok()
                })
                .take_while(|res| ready(res.is_some()))
                .map(|r| r.expect("validated by take_while")),
        );

        let lines: Box<dyn Stream<Item = Bytes> + Send + Unpin> = match &self.state.multiline {
            Some(config) => Box::new(
                LineAgg::new(
                    lines.map(|line| ((), line, ())),
                    line_agg::Logic::new(config.clone()),
                )
                .map(|(_src, line, _context, _lastline_context)| line),
            ),
            None => lines,
        };

        let mut first_frame: Option<Bytes> = None;
        let mut stream = lines.flat_map(|line| {
            if self.state.first_frame_field.is_some() && first_frame.is_none() {
                if !line.iter().all(u8::is_ascii_whitespace) {
                    first_frame = Some(line);
                }
                return futures::stream::iter(Vec::new());
            }

            let events = match self.state.decoder.deserializer_parse(line) {
                Ok((events, _events_size)) => events,
                Err(_error) => {
                    // Error is handled by `codecs::Decoder`, no further handling
                    // is needed here.
                    SmallVec::new()
                }
            };

            let events = events
                .into_iter()
                .map(|mut event: Event| {
                    event = event.with_batch_notifier_option(&batch);
                    if let Some(log_event) = event.maybe_as_log_mut() {
                        handle_single_log(
                            log_event,
                            log_namespace,
                            &s3_event,
                            &metadata,
                            timestamp,
                        );
                        if let (Some(field), Some(frame)) =
                            (&self.state.first_frame_field, &first_frame)
                        {
                            log_namespace.insert_source_metadata(
                                AwsS3Config::NAME,
                                log_event,
                                Some(LegacyKey::Overwrite(field)),
                                path!("first_frame"),
                                frame.clone(),
                            );
                        }
                    }
                    events_received.emit(CountByteSize(1, event.estimated_json_encoded_size_of()));
                    event
                })
                .collect::<Vec<Event>>();
            futures::stream::iter(events)
        });

        let send_error = match self.out.send_event_stream(&mut stream).await {
            Ok(_) => None,
            Err(SendError::Closed) => {
                let (count, _) = stream.size_hint();
                emit!(StreamClosedError { count });
                Some(SendError::Closed)
            }
            Err(SendError::Timeout) => unreachable!("No timeout is configured here"),
        };

        // Up above, `lines` captures `read_error`, and eventually is captured by `stream`,
        // so we explicitly drop it so that we can again utilize `read_error` below.
        drop(stream);

        let bucket = &s3_event.s3.bucket.name;
        let duration = download_start.elapsed();

        if read_error.is_some() {
            emit!(S3ObjectProcessingFailed { bucket, duration });
        } else {
            emit!(S3ObjectProcessingSucceeded { bucket, duration });
        }

        // The BatchNotifier is cloned for each LogEvent in the batch stream, but the last
        // reference must be dropped before the status of the batch is sent to the channel.
        drop(batch);

        if let Some(error) = read_error {
            Err(ProcessingError::ReadObject {
                source: error,
                bucket: s3_event.s3.bucket.name.clone(),
                key: s3_event.s3.object.key.clone(),
            })
        } else if let Some(error) = send_error {
            Err(ProcessingError::PipelineSend {
                source: error,
                bucket: s3_event.s3.bucket.name.clone(),
                key: s3_event.s3.object.key.clone(),
            })
        } else {
            match receiver {
                None => Ok(()),
                Some(receiver) => {
                    let result = receiver.await;
                    match result {
                        BatchStatus::Delivered => {
                            debug!(
                                message = "S3 object from SQS delivered.",
                                bucket = s3_event.s3.bucket.name,
                                key = s3_event.s3.object.key,
                            );
                            Ok(())
                        }
                        BatchStatus::Errored => Err(ProcessingError::ErrorAcknowledgement {
                            bucket: s3_event.s3.bucket.name,
                            key: s3_event.s3.object.key,
                            region: s3_event.aws_region,
                        }),
                        BatchStatus::Rejected => {
                            if self.state.delete_failed_message {
                                warn!(
                                    message =
                                        "S3 object from SQS was rejected. Deleting failed message.",
                                    bucket = s3_event.s3.bucket.name,
                                    key = s3_event.s3.object.key,
                                );
                                Ok(())
                            } else {
                                Err(ProcessingError::ErrorAcknowledgement {
                                    bucket: s3_event.s3.bucket.name,
                                    key: s3_event.s3.object.key,
                                    region: s3_event.aws_region,
                                })
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Extends the visibility timeout of the messages of one receive until it is dropped.
struct VisibilityExtender(tokio::task::JoinHandle<()>);

impl VisibilityExtender {
    fn start(state: &Arc<State>, receipt_handles: Vec<String>) -> Option<Self> {
        if !state.extend_visibility_timeout
            || state.visibility_timeout_secs <= 0
            || receipt_handles.is_empty()
        {
            return None;
        }
        let state = Arc::clone(state);
        let period = Duration::from_secs((state.visibility_timeout_secs as u64 / 2).max(1));
        let task = async move {
            let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                extend_visibility(&state, &receipt_handles).await;
            }
        };
        Some(Self(tokio::spawn(task.in_current_span())))
    }
}

impl Drop for VisibilityExtender {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn extend_visibility(state: &State, receipt_handles: &[String]) {
    let entries = receipt_handles
        .iter()
        .enumerate()
        .map(|(index, receipt_handle)| {
            ChangeMessageVisibilityBatchRequestEntry::builder()
                .id(index.to_string())
                .receipt_handle(receipt_handle)
                .visibility_timeout(state.visibility_timeout_secs)
                .build()
                .expect("all required builder params specified")
        })
        .collect();
    let result: Result<_, SdkError<ChangeMessageVisibilityBatchError, HttpResponse>> = state
        .sqs_client
        .change_message_visibility_batch()
        .queue_url(state.queue_url.clone())
        .set_entries(Some(entries))
        .send()
        .await;
    match result {
        Ok(output) if !output.failed.is_empty() => {
            emit!(SqsMessageVisibilityExtendPartialError {
                entries: output.failed
            });
        }
        Ok(_) => trace!(
            message = "Extended visibility timeout of SQS messages.",
            count = receipt_handles.len(),
        ),
        Err(error) => emit!(SqsMessageVisibilityExtendBatchError {
            count: receipt_handles.len(),
            error,
        }),
    }
}

impl IngestorProcess {
    async fn receive_messages(
        &mut self,
    ) -> Result<Vec<Message>, SdkError<ReceiveMessageError, HttpResponse>> {
        self.state
            .sqs_client
            .receive_message()
            .queue_url(self.state.queue_url.clone())
            .max_number_of_messages(self.state.max_number_of_messages)
            .visibility_timeout(self.state.visibility_timeout_secs)
            .wait_time_seconds(self.state.poll_secs)
            .send()
            .map_ok(|res| res.messages.unwrap_or_default())
            .await
    }

    /// Makes the messages that a shutdown left unfinished visible again at once.
    async fn release_messages(&self, receipt_handles: &[String]) {
        let entries = receipt_handles
            .iter()
            .enumerate()
            .map(|(index, receipt_handle)| {
                ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(receipt_handle)
                    .visibility_timeout(0)
                    .build()
                    .expect("all required builder params specified")
            })
            .collect();
        if let Err(error) = self
            .state
            .sqs_client
            .change_message_visibility_batch()
            .queue_url(self.state.queue_url.clone())
            .set_entries(Some(entries))
            .send()
            .await
        {
            warn!(message = "Failed to release unfinished SQS messages.", %error);
        }
    }

    async fn delete_messages(
        &mut self,
        entries: Vec<DeleteMessageBatchRequestEntry>,
    ) -> Result<DeleteMessageBatchOutput, SdkError<DeleteMessageBatchError, HttpResponse>> {
        self.state
            .sqs_client
            .delete_message_batch()
            .queue_url(self.state.queue_url.clone())
            .set_entries(Some(entries))
            .send()
            .await
    }

    async fn send_messages(
        &mut self,
        entries: Vec<SendMessageBatchRequestEntry>,
        queue_url: String,
    ) -> Result<SendMessageBatchOutput, SdkError<SendMessageBatchError, HttpResponse>> {
        self.state
            .sqs_client
            .send_message_batch()
            .queue_url(queue_url.clone())
            .set_entries(Some(entries))
            .send()
            .await
    }
}

fn handle_single_log(
    log: &mut LogEvent,
    log_namespace: LogNamespace,
    s3_event: &S3EventRecord,
    metadata: &Option<HashMap<String, String>>,
    timestamp: Option<DateTime<Utc>>,
) {
    log_namespace.insert_source_metadata(
        AwsS3Config::NAME,
        log,
        Some(LegacyKey::Overwrite(path!("bucket"))),
        path!("bucket"),
        Bytes::from(s3_event.s3.bucket.name.as_bytes().to_vec()),
    );

    log_namespace.insert_source_metadata(
        AwsS3Config::NAME,
        log,
        Some(LegacyKey::Overwrite(path!("object"))),
        path!("object"),
        Bytes::from(s3_event.s3.object.key.as_bytes().to_vec()),
    );
    log_namespace.insert_source_metadata(
        AwsS3Config::NAME,
        log,
        Some(LegacyKey::Overwrite(path!("region"))),
        path!("region"),
        Bytes::from(s3_event.aws_region.as_bytes().to_vec()),
    );

    if let Some(metadata) = metadata {
        for (key, value) in metadata {
            log_namespace.insert_source_metadata(
                AwsS3Config::NAME,
                log,
                Some(LegacyKey::Overwrite(path!(key))),
                path!("metadata", key.as_str()),
                value.clone(),
            );
        }
    }

    log_namespace.insert_vector_metadata(
        log,
        log_schema().source_type_key(),
        path!("source_type"),
        Bytes::from_static(AwsS3Config::NAME.as_bytes()),
    );

    // This handles the transition from the original timestamp logic. Originally the
    // `timestamp_key` was populated by the `last_modified` time on the object, falling
    // back to calling `now()`.
    match log_namespace {
        LogNamespace::Vector => {
            if let Some(timestamp) = timestamp {
                log.insert(metadata_path!(AwsS3Config::NAME, "timestamp"), timestamp);
            }

            log.insert(metadata_path!("vector", "ingest_timestamp"), Utc::now());
        }
        LogNamespace::Legacy => {
            if let Some(timestamp_key) = log_schema().timestamp_key() {
                log.try_insert(
                    (PathPrefix::Event, timestamp_key),
                    timestamp.unwrap_or_else(Utc::now),
                );
            }
        }
    };
}

// https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct SnsNotification {
    pub message: String,
    pub timestamp: DateTime<Utc>,
}

// https://docs.aws.amazon.com/AmazonS3/latest/userguide/how-to-enable-disable-notification-intro.html
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
enum SqsEvent {
    Event(S3Event),
    EventBridge(EventBridgeS3Event),
    CrowdStrikeFdr(CrowdStrikeFdrEvent),
    TestEvent(S3TestEvent),
}

// A batch notification from a CrowdStrike-hosted Falcon Data Replicator feed. CrowdStrike writes
// the objects to a bucket in its own account and sends this message, not an S3 event, to the
// customer's queue.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrowdStrikeFdrEvent {
    pub bucket: String,
    pub path_prefix: String,
    pub files: Vec<CrowdStrikeFdrFile>,
    /// Milliseconds since the Unix epoch.
    pub timestamp: i64,
    #[serde(default)]
    pub cid: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CrowdStrikeFdrFile {
    pub path: String,
}

impl CrowdStrikeFdrEvent {
    // The notification names no region. CrowdStrike keeps the bucket in the region of the queue,
    // which is the region this source reads from.
    fn into_records(self, region: &str) -> Vec<S3EventRecord> {
        let event_time = Utc
            .timestamp_millis_opt(self.timestamp)
            .single()
            .unwrap_or_else(Utc::now);
        self.files
            .into_iter()
            .map(|file| S3EventRecord {
                event_version: S3EventVersion { major: 2, minor: 1 },
                event_source: "crowdstrike:fdr".to_owned(),
                aws_region: region.to_owned(),
                event_name: S3EventName {
                    kind: "ObjectCreated".to_owned(),
                    name: "Put".to_owned(),
                },
                event_time,
                s3: S3Message {
                    bucket: S3Bucket {
                        name: self.bucket.clone(),
                    },
                    object: S3Object { key: file.path },
                },
            })
            .collect()
    }
}

// https://docs.aws.amazon.com/AmazonS3/latest/userguide/ev-events.html
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct EventBridgeS3Event {
    pub detail_type: String,
    pub source: String,
    pub region: String,
    pub time: DateTime<Utc>,
    pub detail: EventBridgeS3Detail,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct EventBridgeS3Detail {
    pub event_version: S3EventVersion,
    pub bucket: S3Bucket,
    pub object: EventBridgeS3Object,
    #[serde(default)]
    pub reason: String,
}

// Unlike native S3 notifications, EventBridge does not URL-encode the object key.
#[derive(Clone, Debug, Deserialize)]
pub struct EventBridgeS3Object {
    pub key: String,
}

impl From<EventBridgeS3Event> for S3EventRecord {
    fn from(event: EventBridgeS3Event) -> Self {
        // "Object Created" -> "ObjectCreated", matching the native event-name kinds.
        let kind = event.detail_type.replace(' ', "");
        S3EventRecord {
            event_version: event.detail.event_version,
            event_source: event.source,
            aws_region: event.region,
            event_name: S3EventName {
                kind,
                name: event.detail.reason,
            },
            event_time: event.time,
            s3: S3Message {
                bucket: event.detail.bucket,
                object: S3Object {
                    key: event.detail.object.key,
                },
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct S3TestEvent {
    pub service: String,
    pub event: S3EventName,
    pub bucket: String,
}

// https://docs.aws.amazon.com/AmazonS3/latest/dev/notification-content-structure.html
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct S3Event {
    pub records: Vec<S3EventRecord>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct S3EventRecord {
    pub event_version: S3EventVersion,
    pub event_source: String,
    pub aws_region: String,
    pub event_name: S3EventName,
    pub event_time: DateTime<Utc>,

    pub s3: S3Message,
}

#[derive(Clone, Debug)]
pub struct S3EventVersion {
    pub major: u64,
    pub minor: u64,
}

impl From<S3EventVersion> for semver::Version {
    fn from(v: S3EventVersion) -> semver::Version {
        semver::Version::new(v.major, v.minor, 0)
    }
}

// https://docs.aws.amazon.com/AmazonS3/latest/dev/notification-content-structure.html
// <major>.<minor>
impl<'de> Deserialize<'de> for S3EventVersion {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error;

        let s = String::deserialize(deserializer)?;

        let mut parts = s.splitn(2, '.');

        let major = parts
            .next()
            .ok_or_else(|| D::Error::custom("Missing major version number"))?
            .parse::<u64>()
            .map_err(D::Error::custom)?;

        let minor = parts
            .next()
            .ok_or_else(|| D::Error::custom("Missing minor version number"))?
            .parse::<u64>()
            .map_err(D::Error::custom)?;

        Ok(S3EventVersion { major, minor })
    }
}

impl Serialize for S3EventVersion {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format!("{}.{}", self.major, self.minor))
    }
}

#[derive(Clone, Debug)]
pub struct S3EventName {
    pub kind: String,
    pub name: String,
}

// https://docs.aws.amazon.com/AmazonS3/latest/dev/NotificationHowTo.html#supported-notification-event-types
//
// we could use enums here, but that seems overly brittle as deserialization would break if they
// add new event types or names
impl<'de> Deserialize<'de> for S3EventName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error;

        let s = String::deserialize(deserializer)?;

        let mut parts = s.splitn(2, ':');

        let kind = parts
            .next()
            .ok_or_else(|| D::Error::custom("Missing event kind"))?
            .parse::<String>()
            .map_err(D::Error::custom)?;

        let name = parts
            .next()
            .ok_or_else(|| D::Error::custom("Missing event name"))?
            .parse::<String>()
            .map_err(D::Error::custom)?;

        Ok(S3EventName { kind, name })
    }
}

impl Serialize for S3EventName {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format!("{}:{}", self.kind, self.name))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Message {
    pub bucket: S3Bucket,
    pub object: S3Object,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Bucket {
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Object {
    // S3ObjectKeys are URL encoded
    // https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html
    #[serde(with = "urlencoded_string")]
    pub key: String,
}

mod urlencoded_string {
    use percent_encoding::{percent_decode, utf8_percent_encode};

    pub fn deserialize<'de, D>(deserializer: D) -> Result<String, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        use serde::de::Error;

        serde::de::Deserialize::deserialize(deserializer).and_then(|s: &[u8]| {
            let decoded = if s.contains(&b'+') {
                // AWS encodes spaces as `+` rather than `%20`, so we first need to handle this.
                let s = s
                    .iter()
                    .map(|c| if *c == b'+' { b' ' } else { *c })
                    .collect::<Vec<_>>();
                percent_decode(&s).decode_utf8().map(Into::into)
            } else {
                percent_decode(s).decode_utf8().map(Into::into)
            };

            decoded
                .map_err(|err| D::Error::custom(format!("error url decoding S3 object key: {err}")))
        })
    }

    pub fn serialize<S>(s: &str, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::ser::Serializer,
    {
        serializer.serialize_str(
            &utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).collect::<String>(),
        )
    }
}

#[test]
fn test_key_deserialize() {
    let value = serde_json::from_str(r#"{"key": "noog+nork"}"#).unwrap();
    assert_eq!(
        S3Object {
            key: "noog nork".to_string(),
        },
        value
    );

    let value = serde_json::from_str(r#"{"key": "noog%2bnork"}"#).unwrap();
    assert_eq!(
        S3Object {
            key: "noog+nork".to_string(),
        },
        value
    );
}

#[test]
fn test_s3_testevent() {
    let value: S3TestEvent = serde_json::from_str(
        r#"{
        "Service":"Amazon S3",
        "Event":"s3:TestEvent",
        "Time":"2014-10-13T15:57:02.089Z",
        "Bucket":"bucketname",
        "RequestId":"5582815E1AEA5ADF",
        "HostId":"8cLeGAmw098X5cv4Zkwcmo8vvZa3eH3eKxsPzbB9wrR+YstdA6Knx4Ip8EXAMPLE"
     }"#,
    )
    .unwrap();

    assert_eq!(value.service, "Amazon S3".to_string());
    assert_eq!(value.bucket, "bucketname".to_string());
    assert_eq!(value.event.kind, "s3".to_string());
    assert_eq!(value.event.name, "TestEvent".to_string());
}

#[test]
fn test_s3_sns_testevent() {
    let sns_value: SnsNotification = serde_json::from_str(
        r#"{
        "Type" : "Notification",
        "MessageId" : "63a3f6b6-d533-4a47-aef9-fcf5cf758c76",
        "TopicArn" : "arn:aws:sns:us-west-2:123456789012:MyTopic",
        "Subject" : "Testing publish to subscribed queues",
        "Message" : "{\"Bucket\":\"bucketname\",\"Event\":\"s3:TestEvent\",\"HostId\":\"8cLeGAmw098X5cv4Zkwcmo8vvZa3eH3eKxsPzbB9wrR+YstdA6Knx4Ip8EXAMPLE\",\"RequestId\":\"5582815E1AEA5ADF\",\"Service\":\"Amazon S3\",\"Time\":\"2014-10-13T15:57:02.089Z\"}",
        "Timestamp" : "2012-03-29T05:12:16.901Z",
        "SignatureVersion" : "1",
        "Signature" : "EXAMPLEnTrFPa3...",
        "SigningCertURL" : "https://sns.us-west-2.amazonaws.com/SimpleNotificationService-f3ecfb7224c7233fe7bb5f59f96de52f.pem",
        "UnsubscribeURL" : "https://sns.us-west-2.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=arn:aws:sns:us-west-2:123456789012:MyTopic:c7fe3a54-ab0e-4ec2-88e0-db410a0f2bee"
     }"#,
    ).unwrap();

    assert_eq!(
        sns_value.timestamp,
        DateTime::parse_from_rfc3339("2012-03-29T05:12:16.901Z")
            .unwrap()
            .to_utc()
    );

    let value: S3TestEvent = serde_json::from_str(sns_value.message.as_ref()).unwrap();

    assert_eq!(value.service, "Amazon S3".to_string());
    assert_eq!(value.bucket, "bucketname".to_string());
    assert_eq!(value.event.kind, "s3".to_string());
    assert_eq!(value.event.name, "TestEvent".to_string());
}

#[test]
fn parse_sqs_config() {
    let config: Config = toml::from_str(
        r#"
            queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"
        "#,
    )
    .unwrap();
    assert_eq!(
        config.queue_url,
        "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"
    );
    assert!(config.deferred.is_none());

    let config: Config = toml::from_str(
        r#"
            queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"
            [deferred]
            queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyDeferredQueue"
            max_age_secs = 3600
        "#,
    )
    .unwrap();
    assert_eq!(
        config.queue_url,
        "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"
    );
    let Some(deferred) = config.deferred else {
        panic!("Expected deferred config");
    };
    assert_eq!(
        deferred.queue_url,
        "https://sqs.us-east-1.amazonaws.com/123456789012/MyDeferredQueue"
    );
    assert_eq!(deferred.max_age_secs, 3600);

    let test: Result<Config, toml::de::Error> = toml::from_str(
        r#"
            queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"
            [deferred]
            max_age_secs = 3600
        "#,
    );
    assert!(test.is_err());

    let test: Result<Config, toml::de::Error> = toml::from_str(
        r#"
            queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"
            [deferred]
            queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyDeferredQueue"
        "#,
    );
    assert!(test.is_err());
}

#[test]
fn parse_sqs_config_object_concurrency_per_message() {
    let queue_url = r#"queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue""#;

    let config: Config = toml::from_str(queue_url).unwrap();
    assert_eq!(config.object_concurrency_per_message.get(), 1);

    let config: Config =
        toml::from_str(&format!("{queue_url}\nobject_concurrency_per_message = 8")).unwrap();
    assert_eq!(config.object_concurrency_per_message.get(), 8);

    let test: Result<Config, toml::de::Error> =
        toml::from_str(&format!("{queue_url}\nobject_concurrency_per_message = 0"));
    assert!(test.is_err());
}

#[test]
fn parse_sqs_config_extend_visibility_timeout() {
    let queue_url = r#"queue_url = "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue""#;

    let config: Config = toml::from_str(queue_url).unwrap();
    assert!(!config.extend_visibility_timeout);

    let config: Config =
        toml::from_str(&format!("{queue_url}\nextend_visibility_timeout = true")).unwrap();
    assert!(config.extend_visibility_timeout);
}

// A real body that no variant matches, kept as a regression case for the parse
// failure the delete gate acts on. This one is CloudTrail's own log-file-delivery
// notification, which a trail publishes when its SNS topic is shared with the
// bucket's S3 event topic.
#[test]
fn test_unrecognized_notification_fails_to_parse() {
    let body = r#"{"s3Bucket":"eu-prod-cloudtraillogs","s3ObjectKey":["cloudtrail/AWSLogs/665168952601/CloudTrail/us-east-1/2026/09/19/665168952601_CloudTrail_us-east-1_20260919T1305Z_g01urzqsneIKLYfW.json.gz"]}"#;

    assert!(serde_json::from_str::<SqsEvent>(body).is_err());
}

#[cfg(test)]
fn eventbridge_body(detail_type: &str, key: &str, reason: &str) -> String {
    format!(
        r#"{{
            "version": "0",
            "id": "17793124-05d4-b198-2fde-7ededc63b103",
            "detail-type": "{detail_type}",
            "source": "aws.s3",
            "account": "111122223333",
            "time": "2021-11-12T00:00:00Z",
            "region": "ca-central-1",
            "resources": ["arn:aws:s3:::amzn-s3-demo-bucket1"],
            "detail": {{
                "version": "0",
                "event-version": "1.2",
                "bucket": {{
                    "name": "amzn-s3-demo-bucket1",
                    "aws-generated-tags": {{"aws:cloudformation:logical-id": "S3DemoBucket"}}
                }},
                "object": {{
                    "key": "{key}",
                    "size": 5,
                    "etag": "b1946ac92492d2347c6235b4d2611184",
                    "version-id": "IYV3p45BT0ac8hjHg1houSdS1a.Mro8e",
                    "sequencer": "617f08299329d189"
                }},
                "request-id": "N4N7GDK58NMKJ12R",
                "requester": "123456789012",
                "source-ip-address": "192.0.2.1",
                "reason": "{reason}"
            }}
        }}"#
    )
}

#[test]
fn test_eventbridge_object_created() {
    let body = eventbridge_body("Object Created", "logs/example-key.json.gz", "PutObject");
    let SqsEvent::EventBridge(event) = serde_json::from_str::<SqsEvent>(&body).unwrap() else {
        panic!("expected an EventBridge event");
    };
    assert_eq!(event.detail.event_version.major, 1);

    let record: S3EventRecord = event.into();
    assert_eq!(record.event_name.kind, "ObjectCreated");
    assert_eq!(record.event_name.name, "PutObject");
    assert_eq!(record.event_source, "aws.s3");
    assert_eq!(record.aws_region, "ca-central-1");
    assert_eq!(
        record.event_time,
        Utc.with_ymd_and_hms(2021, 11, 12, 0, 0, 0).unwrap()
    );
    assert_eq!(record.s3.bucket.name, "amzn-s3-demo-bucket1");
    assert_eq!(record.s3.object.key, "logs/example-key.json.gz");
}

#[test]
fn test_eventbridge_object_deleted() {
    let body = eventbridge_body("Object Deleted", "example-key", "DeleteObject");
    let SqsEvent::EventBridge(event) = serde_json::from_str::<SqsEvent>(&body).unwrap() else {
        panic!("expected an EventBridge event");
    };
    let record: S3EventRecord = event.into();
    assert_eq!(record.event_name.kind, "ObjectDeleted");
}

#[test]
fn test_eventbridge_restore_without_reason() {
    let body = eventbridge_body("Object Restore Completed", "example-key", "")
        .replace(r#""reason": """#, r#""source-storage-class": "GLACIER""#);
    let SqsEvent::EventBridge(event) = serde_json::from_str::<SqsEvent>(&body).unwrap() else {
        panic!("expected an EventBridge event");
    };
    let record: S3EventRecord = event.into();
    assert_eq!(record.event_name.kind, "ObjectRestoreCompleted");
    assert_eq!(record.event_name.name, "");
}

#[test]
fn test_eventbridge_key_is_not_url_decoded() {
    let body = eventbridge_body("Object Created", "eb test/a b+c%d.txt", "PutObject");
    let SqsEvent::EventBridge(event) = serde_json::from_str::<SqsEvent>(&body).unwrap() else {
        panic!("expected an EventBridge event");
    };
    let record: S3EventRecord = event.into();
    assert_eq!(record.s3.object.key, "eb test/a b+c%d.txt");
}

#[cfg(test)]
fn crowdstrike_fdr_body() -> &'static str {
    r#"{
        "cid": "0123456789abcdef0123456789abcdef",
        "timestamp": 1700000000123,
        "fileCount": 2,
        "totalSize": 2048,
        "bucket": "cs-prod-cannon-example-s3alias",
        "pathPrefix": "feed0000-00000000/data/5f3c2c1e-1111-2222-3333-444455556666",
        "files": [
            {"path": "feed0000-00000000/data/5f3c2c1e-1111-2222-3333-444455556666/part-00000.gz", "size": 1024, "checksum": "a"},
            {"path": "feed0000-00000000/data/5f3c2c1e-1111-2222-3333-444455556666/part-00001.gz", "size": 1024, "checksum": "b"}
        ]
    }"#
}

#[test]
fn test_crowdstrike_fdr_batch() {
    let SqsEvent::CrowdStrikeFdr(event) =
        serde_json::from_str::<SqsEvent>(crowdstrike_fdr_body()).unwrap()
    else {
        panic!("expected a CrowdStrike FDR event");
    };
    assert_eq!(event.cid, "0123456789abcdef0123456789abcdef");

    let records = event.into_records("us-west-1");
    assert_eq!(records.len(), 2);
    for (record, part) in records.iter().zip(["part-00000.gz", "part-00001.gz"]) {
        assert_eq!(record.event_name.kind, "ObjectCreated");
        assert_eq!(record.aws_region, "us-west-1");
        assert_eq!(record.s3.bucket.name, "cs-prod-cannon-example-s3alias");
        assert_eq!(
            record.s3.object.key,
            format!("feed0000-00000000/data/5f3c2c1e-1111-2222-3333-444455556666/{part}")
        );
        assert_eq!(
            record.event_time,
            Utc.timestamp_millis_opt(1700000000123).single().unwrap()
        );
    }
}

#[test]
fn test_crowdstrike_fdr_empty_batch() {
    let body = crowdstrike_fdr_body().replace(r#""files": ["#, r#""files": [], "ignored": ["#);
    let SqsEvent::CrowdStrikeFdr(event) = serde_json::from_str::<SqsEvent>(&body).unwrap() else {
        panic!("expected a CrowdStrike FDR event");
    };
    assert!(event.into_records("us-west-1").is_empty());
}

#[test]
fn test_eventbridge_via_sns() {
    let inner = eventbridge_body("Object Created", "example-key", "PutObject");
    let sns_body = serde_json::json!({
        "Type": "Notification",
        "MessageId": "82833b5c-8d5d-56d0-b0e1-7511f8253eb8",
        "TopicArn": "arn:aws:sns:us-east-1:111122223333:Topic",
        "Message": inner,
        "Timestamp": "2021-11-12T00:00:01.000Z",
    })
    .to_string();
    let sns: SnsNotification = serde_json::from_str(&sns_body).unwrap();
    assert!(matches!(
        serde_json::from_str::<SqsEvent>(&sns.message).unwrap(),
        SqsEvent::EventBridge(_)
    ));
}
