//! The service-neutral parts of the cloud message sinks (SQS, SNS, and
//! later Kinesis and Pub/Sub): unique ids, message preparation, and
//! delivery in order per key with whole-call resend
//! (`specs/cloud-sinks-design.md`).

pub(crate) mod deliver;
pub(crate) mod ids;
pub(crate) mod prepare;
