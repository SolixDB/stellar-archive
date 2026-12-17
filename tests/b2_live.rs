//! Task 5 acceptance, live (needs a B2 test bucket). Credentials from env only, never committed:
//! AWS_ENDPOINT, AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, B2_TEST_BUCKET.

/// TODO(5.2): pack chunk 0 to s3://$B2_TEST_BUCKET; range-read the .idx and 3 records of the .lcm
///            back; byte-identical to a local pack.
#[tokio::test]
#[ignore = "live: B2"]
async fn chunk_on_b2_reads_back_identical() {
    todo!("5.2")
}

/// TODO(5.3): closes O5: multipart with a short last part completes; start an upload, list it
///            (`list_multipart_uploads` or B2 native), abort it, list again → gone.
#[tokio::test]
#[ignore = "live: B2"]
async fn unfinished_uploads_can_be_listed_and_aborted() {
    todo!("5.3")
}
