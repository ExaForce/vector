use std::{
    io::{Read, Write},
    time::Duration,
};

use bytes::Bytes;
use hyper::Body;
use proptest::{prelude::*, sample::Index, test_runner::TestCaseError};
use tokio::io::AsyncReadExt;
use wiremock::{
    Mock, MockServer, Request, Respond, ResponseTemplate,
    matchers::{method, path, path_regex},
};

use vector_lib::lookup::lookup_v2::OptionalValuePath;

use super::{Compression, GcsSourceConfig, gcs_object_decoder};
use crate::{
    SourceSender,
    config::{SourceConfig, SourceContext},
    event::Event,
    test_util::collect_ready,
};

const GZIP_MAGIC: &[u8] = &[0x1f, 0x8b];
const ZSTD_MAGIC: &[u8] = &[0x28, 0xb5, 0x2f, 0xfd];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stored {
    Plain,
    Gzip { members: usize },
    Zstd,
}

#[derive(Clone, Debug)]
struct StoredObject {
    key: String,
    payload: Vec<u8>,
    stored: Stored,
    content_encoding: Option<&'static str>,
    content_type: Option<&'static str>,
    no_transform: bool,
}

#[derive(Clone, Debug)]
struct GcsResponse {
    content_encoding: Option<String>,
    content_type: Option<String>,
    transformations: Option<String>,
    body: Vec<u8>,
}

fn gzip_member(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn gzip_members(data: &[u8], members: usize) -> Vec<u8> {
    let part_len = data.len().div_ceil(members.max(1)).max(1);
    data.chunks(part_len).flat_map(gzip_member).collect()
}

fn gunzip_all(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    flate2::read::MultiGzDecoder::new(data)
        .read_to_end(&mut out)
        .unwrap();
    out
}

impl StoredObject {
    fn stored_bytes(&self) -> Vec<u8> {
        match self.stored {
            Stored::Plain => self.payload.clone(),
            Stored::Gzip { members } => gzip_members(&self.payload, members),
            Stored::Zstd => zstd::encode_all(self.payload.as_slice(), 0).unwrap(),
        }
    }
}

/// Models GCS decompressive transcoding:
/// https://cloud.google.com/storage/docs/transcoding#decompressive_transcoding
/// The headers match a real response for a Cloudflare Logpush object fetched with
/// `Accept-Encoding: identity`.
fn gcs_respond(object: &StoredObject, accept_encoding: &str) -> GcsResponse {
    let stored = object.stored_bytes();
    let transcode = object.content_encoding == Some("gzip")
        && !object.no_transform
        && !accept_encoding.contains("gzip")
        && stored.starts_with(GZIP_MAGIC);
    if transcode {
        GcsResponse {
            content_encoding: None,
            content_type: object.content_type.map(str::to_owned),
            transformations: Some("gunzipped".to_owned()),
            body: gunzip_all(&stored),
        }
    } else {
        GcsResponse {
            content_encoding: object.content_encoding.map(str::to_owned),
            content_type: object.content_type.map(str::to_owned),
            transformations: None,
            body: stored,
        }
    }
}

fn chunked_body(body: &[u8], splits: &[Index]) -> Body {
    let mut cuts: Vec<usize> = splits.iter().map(|i| i.index(body.len() + 1)).collect();
    cuts.push(0);
    cuts.push(body.len());
    cuts.sort_unstable();
    cuts.dedup();
    let chunks: Vec<Result<Bytes, std::io::Error>> = cuts
        .windows(2)
        .map(|w| Ok(Bytes::copy_from_slice(&body[w[0]..w[1]])))
        .collect();
    Body::wrap_stream(futures::stream::iter(chunks))
}

async fn decode(
    compression: Compression,
    key: &str,
    response: &GcsResponse,
    splits: &[Index],
) -> std::io::Result<Vec<u8>> {
    let mut reader = gcs_object_decoder(
        compression,
        key,
        response.content_encoding.as_deref(),
        response.content_type.as_deref(),
        chunked_body(&response.body, splits),
    )
    .await;
    let mut out = Vec::new();
    reader.read_to_end(&mut out).await?;
    Ok(out)
}

fn block_on<F>(future: F) -> Result<(), TestCaseError>
where
    F: std::future::Future<Output = Result<(), TestCaseError>>,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn starts_with_magic(data: &[u8]) -> bool {
    data.starts_with(GZIP_MAGIC) || data.starts_with(ZSTD_MAGIC)
}

fn ndjson_payload() -> impl Strategy<Value = Vec<u8>> {
    let line = (
        "[0-9a-f]{32}",
        prop::sample::select(vec!["create", "update", "delete", "login"]),
        "[a-z0-9-]{1,20}",
        0u8..60,
    )
        .prop_map(|(account, action, resource, second)| {
            format!(
                r#"{{"AccountID":"{account}","ActionType":"{action}","ResourceID":"{resource}","When":"2024-01-01T00:00:{second:02}Z"}}"#
            )
        });
    prop::collection::vec(line, 1..30).prop_map(|lines| (lines.join("\n") + "\n").into_bytes())
}

/// A payload that is not itself compressed. A transcoded body equal to a gzip or zstd
/// stream is indistinguishable from an untranscoded one by its bytes alone.
fn payload() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        ndjson_payload(),
        prop::collection::vec(any::<u8>(), 1..2048)
            .prop_filter("not compressed", |p| { !starts_with_magic(p) }),
    ]
}

/// Objects whose metadata does not contradict their bytes, with at least one hint
/// (`Content-Encoding`, `Content-Type` or key suffix) when the object is compressed.
fn honest_object() -> impl Strategy<Value = StoredObject> {
    let stored = prop_oneof![
        Just(Stored::Plain),
        (1usize..=3).prop_map(|members| Stored::Gzip { members }),
        Just(Stored::Zstd),
    ];
    (
        payload(),
        stored,
        any::<Index>(),
        any::<Index>(),
        any::<Index>(),
        any::<bool>(),
    )
        .prop_map(|(payload, stored, ce, ct, suffix, no_transform)| {
            let neutral_types: &[Option<&'static str>] = &[
                None,
                Some("application/json"),
                Some("text/plain"),
                Some("application/octet-stream"),
            ];
            let (encodings, types, suffixes): (
                Vec<Option<&'static str>>,
                Vec<Option<&'static str>>,
                Vec<&'static str>,
            ) = match stored {
                Stored::Plain => (
                    vec![None],
                    neutral_types.to_vec(),
                    vec!["", ".log", ".json"],
                ),
                Stored::Gzip { .. } => (
                    vec![None, Some("gzip")],
                    [
                        neutral_types,
                        &[Some("application/gzip"), Some("application/x-gzip")],
                    ]
                    .concat(),
                    vec!["", ".log", ".json", ".gz", ".log.gz"],
                ),
                Stored::Zstd => (
                    vec![None, Some("zstd")],
                    [neutral_types, &[Some("application/zstd")]].concat(),
                    vec!["", ".log", ".zst", ".log.zst"],
                ),
            };
            let mut object = StoredObject {
                key: String::new(),
                payload,
                stored,
                content_encoding: *ce.get(&encodings),
                content_type: *ct.get(&types),
                no_transform,
            };
            let mut key_suffix = *suffix.get(&suffixes);
            let hinted = object.content_encoding.is_some()
                || matches!(
                    object.content_type,
                    Some("application/gzip" | "application/x-gzip" | "application/zstd")
                )
                || key_suffix.ends_with(".gz")
                || key_suffix.ends_with(".zst");
            if stored != Stored::Plain && !hinted {
                key_suffix = if stored == Stored::Zstd {
                    ".zst"
                } else {
                    ".gz"
                };
            }
            object.key = format!("logs/20240101/20240101T000000Z_0a1b2c3d{key_suffix}");
            object
        })
}

fn accept_encoding() -> impl Strategy<Value = &'static str> {
    prop::sample::select(vec!["identity", "gzip", "gzip, deflate", "br"])
}

fn logpush_object() -> StoredObject {
    StoredObject {
        key: "logs/20240101/20240101T000000Z_20240101T000030Z_0a1b2c3d.log.gz".to_owned(),
        payload: br#"{"AccountID":"0123456789abcdef0123456789abcdef","ActionType":"update"}
{"AccountID":"0123456789abcdef0123456789abcdef","ActionType":"login"}
"#
        .to_vec(),
        stored: Stored::Gzip { members: 1 },
        content_encoding: Some("gzip"),
        content_type: Some("application/json"),
        no_transform: false,
    }
}

#[test]
fn model_matches_observed_gcs_transcoding() {
    let object = logpush_object();
    let identity = gcs_respond(&object, "identity");
    assert_eq!(identity.content_encoding, None);
    assert_eq!(identity.transformations.as_deref(), Some("gunzipped"));
    assert_eq!(identity.body, object.payload);

    let gzip = gcs_respond(&object, "gzip");
    assert_eq!(gzip.content_encoding.as_deref(), Some("gzip"));
    assert!(gzip.body.starts_with(GZIP_MAGIC));
    assert_eq!(gunzip_all(&gzip.body), object.payload);
}

#[tokio::test]
async fn logpush_transcoded_object_is_read() {
    let object = logpush_object();
    for accept in ["identity", "gzip"] {
        let response = gcs_respond(&object, accept);
        let decoded = decode(Compression::Auto, &object.key, &response, &[])
            .await
            .unwrap_or_else(|error| panic!("Accept-Encoding {accept}: {error}"));
        assert_eq!(decoded, object.payload, "Accept-Encoding {accept}");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn auto_reads_any_honest_object(
        object in honest_object(),
        accept in accept_encoding(),
        splits in prop::collection::vec(any::<Index>(), 0..6),
    ) {
        let response = gcs_respond(&object, accept);
        block_on(async {
            let decoded = decode(Compression::Auto, &object.key, &response, &splits).await;
            prop_assert!(decoded.is_ok(), "{object:?} via {accept}: {decoded:?}");
            prop_assert_eq!(decoded.unwrap(), object.payload.clone());
            Ok(())
        })?;
    }

    #[test]
    fn explicit_compression_matching_the_body_is_read(
        object in honest_object(),
        splits in prop::collection::vec(any::<Index>(), 0..6),
    ) {
        let response = gcs_respond(&object, "gzip");
        let compression = if response.body.starts_with(GZIP_MAGIC) {
            Compression::Gzip
        } else if response.body.starts_with(ZSTD_MAGIC) {
            Compression::Zstd
        } else {
            Compression::None
        };
        block_on(async {
            let decoded = decode(compression, &object.key, &response, &splits).await;
            prop_assert_eq!(decoded.ok(), Some(object.payload.clone()));
            Ok(())
        })?;
    }

    #[test]
    fn explicit_compression_is_never_overridden(
        payload in payload(),
        compression in prop::sample::select(vec![Compression::Gzip, Compression::Zstd]),
    ) {
        let response = GcsResponse {
            content_encoding: None,
            content_type: Some("application/json".to_owned()),
            transformations: None,
            body: payload,
        };
        block_on(async {
            let decoded = decode(compression, "object.log", &response, &[]).await;
            prop_assert!(decoded.is_err(), "{compression:?} read an uncompressed body");
            Ok(())
        })?;
    }

    #[test]
    fn decoder_never_panics(
        body in prop::collection::vec(any::<u8>(), 0..512),
        magic in prop::sample::select(vec![&[][..], GZIP_MAGIC, ZSTD_MAGIC]),
        content_encoding in prop::sample::select(vec![None, Some("gzip"), Some("zstd"), Some("br"), Some("")]),
        content_type in prop::sample::select(vec![None, Some("application/gzip"), Some("application/zstd"), Some("text/plain")]),
        key in prop::sample::select(vec!["a", "a.gz", "a.zst", "a.log.gz", ".gz", ""]),
        compression in prop::sample::select(vec![Compression::Auto, Compression::None, Compression::Gzip, Compression::Zstd]),
        splits in prop::collection::vec(any::<Index>(), 0..6),
    ) {
        let response = GcsResponse {
            content_encoding: content_encoding.map(str::to_owned),
            content_type: content_type.map(str::to_owned),
            transformations: None,
            body: [magic, body.as_slice()].concat(),
        };
        block_on(async {
            let _ = decode(compression, key, &response, &splits).await;
            Ok(())
        })?;
    }
}

struct GcsObjectResponder(StoredObject);

impl Respond for GcsObjectResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let accept = request
            .headers
            .get("accept-encoding")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let response = gcs_respond(&self.0, accept);
        let mut template = ResponseTemplate::new(200).set_body_bytes(response.body);
        if let Some(value) = response.content_encoding {
            template = template.insert_header("content-encoding", value);
        }
        if let Some(value) = response.content_type {
            template = template.insert_header("content-type", value);
        }
        if let Some(value) = response.transformations {
            template = template.insert_header("x-guploader-response-body-transformations", value);
        }
        template
    }
}

const PROJECT: &str = "proj";
const SUBSCRIPTION: &str = "sub";
const BUCKET: &str = "logpush-bucket";
const ACK_ID: &str = "ack-1";

async fn mock_gcp(object: StoredObject) -> MockServer {
    let server = MockServer::start().await;
    let subscription = format!("/v1/projects/{PROJECT}/subscriptions/{SUBSCRIPTION}");
    let notification = serde_json::json!({
        "receivedMessages": [{
            "ackId": ACK_ID,
            "message": {
                "attributes": {
                    "bucketId": BUCKET,
                    "objectId": object.key,
                    "eventType": "OBJECT_FINALIZE",
                },
                "messageId": "msg-1",
            },
        }],
    });
    Mock::given(method("POST"))
        .and(path(format!("{subscription}:pull")))
        .respond_with(ResponseTemplate::new(200).set_body_json(notification))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("{subscription}:pull")))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .with_priority(2)
        .mount(&server)
        .await;
    for call in ["modifyAckDeadline", "acknowledge"] {
        Mock::given(method("POST"))
            .and(path(format!("{subscription}:{call}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path_regex(format!("^/storage/v1/b/{BUCKET}/o/.+")))
        .respond_with(GcsObjectResponder(object))
        .mount(&server)
        .await;
    server
}

fn source_config(endpoint: &str, framing: &str) -> GcsSourceConfig {
    toml::from_str(&format!(
        r#"
            project = "{PROJECT}"
            endpoint = "{endpoint}"
            auth.skip_authentication = true
            framing.method = "{framing}"
            decoding.codec = "bytes"

            [pubsub]
            subscription = "{SUBSCRIPTION}"
            endpoint = "{endpoint}"
            poll_secs = 1
            client_concurrency = 1
        "#
    ))
    .unwrap()
}

async fn acknowledged(server: &MockServer) -> bool {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .any(|request| {
            request.url.path().ends_with(":acknowledge")
                && String::from_utf8_lossy(&request.body).contains(ACK_ID)
        })
}

/// The source pulls again right after it finishes a message, whether it acked it or not.
async fn notification_handled(server: &MockServer) -> bool {
    let pulls = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|request| request.url.path().ends_with(":pull"))
        .count();
    pulls >= 2 || acknowledged(server).await
}

struct SourceRun {
    messages: Vec<Vec<u8>>,
    first_frames: Vec<Option<Vec<u8>>>,
    acknowledged: bool,
    accept_encodings: Vec<String>,
}

async fn run_source(
    object: StoredObject,
    framing: &str,
    first_frame_field: Option<&str>,
) -> SourceRun {
    let server = mock_gcp(object).await;
    let (tx, rx) = SourceSender::new_test();
    let mut config = source_config(&server.uri(), framing);
    if let Some(field) = first_frame_field {
        config.first_frame_field = OptionalValuePath::new(field);
    }
    let source = config
        .build(SourceContext::new_test(tx, None))
        .await
        .unwrap();
    let handle = tokio::spawn(source);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !notification_handled(&server).await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.abort();
    let _ = handle.await;

    // Ingestor::run spawns its workers, so the channel stays open after the abort.
    let events: Vec<Event> = collect_ready(rx).await;
    let field_bytes = |event: &Event, field: &str| {
        event
            .as_log()
            .get(field)
            .and_then(|value| value.as_bytes())
            .map(|bytes| bytes.to_vec())
    };
    let messages = events
        .iter()
        .map(|event| field_bytes(event, "message").unwrap_or_default())
        .collect();
    let first_frames = events
        .iter()
        .map(|event| first_frame_field.and_then(|field| field_bytes(event, field)))
        .collect();
    let accept_encodings = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|request| request.url.path().starts_with("/storage/"))
        .map(|request| {
            request
                .headers
                .get("accept-encoding")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned()
        })
        .collect();
    SourceRun {
        messages,
        first_frames,
        acknowledged: acknowledged(&server).await,
        accept_encodings,
    }
}

#[tokio::test]
async fn source_ingests_logpush_object_and_acks() {
    let object = logpush_object();
    let run = run_source(object.clone(), "bytes", None).await;
    assert_eq!(run.accept_encodings, vec!["gzip".to_owned()]);
    assert_eq!(run.messages, vec![object.payload]);
    assert!(run.acknowledged);
}

fn gzip_csv_object(payload: &[u8]) -> StoredObject {
    StoredObject {
        key: "logs/20240101/flow.csv.gz".to_owned(),
        payload: payload.to_vec(),
        stored: Stored::Gzip { members: 1 },
        content_encoding: None,
        content_type: Some("text/csv"),
        no_transform: false,
    }
}

#[tokio::test]
async fn first_frame_is_added_to_each_later_event() {
    let object = gzip_csv_object(b"\n  \nversion,a,b\n1,2,3\n4,5,6\n");
    let run = run_source(object, "newline_delimited", Some("header")).await;
    assert_eq!(run.messages, vec![b"1,2,3".to_vec(), b"4,5,6".to_vec()]);
    assert_eq!(run.first_frames, vec![Some(b"version,a,b".to_vec()); 2]);
    assert!(run.acknowledged);
}

#[tokio::test]
async fn object_with_only_a_first_frame_is_acked_without_events() {
    let object = gzip_csv_object(b"version,a,b\n");
    let run = run_source(object, "newline_delimited", Some("header")).await;
    assert_eq!(run.messages, Vec::<Vec<u8>>::new());
    assert!(run.acknowledged);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn source_ingests_and_acks_any_honest_object(
        object in honest_object(),
        framing in prop::sample::select(vec!["bytes", "newline_delimited"]),
    ) {
        block_on(async {
            let run = run_source(object.clone(), framing, None).await;
            prop_assert!(
                run.accept_encodings.iter().all(|value| value.contains("gzip")),
                "download sent Accept-Encoding {:?}",
                run.accept_encodings
            );
            let expected: Vec<Vec<u8>> = if framing == "bytes" {
                vec![object.payload.clone()]
            } else {
                // The newline framer emits an empty line as an empty event, but nothing for
                // the empty rest after a trailing newline.
                let payload = object.payload.strip_suffix(b"\n").unwrap_or(&object.payload);
                payload.split(|byte| *byte == b'\n').map(<[u8]>::to_vec).collect()
            };
            prop_assert_eq!(&run.messages, &expected, "{:?}", object);
            prop_assert!(run.acknowledged, "message not acknowledged for {:?}", object);
            Ok(())
        })?;
    }
}
