use prost::Message;
use prost_types::{FileDescriptorSet, field_descriptor_proto::Type};

#[test]
fn generated_descriptor_matches_the_single_versioned_unary_contract() {
    let bytes = include_bytes!(concat!(env!("OUT_DIR"), "/admission-descriptor.bin"));
    let schema = FileDescriptorSet::decode(bytes.as_slice()).unwrap();
    let [file] = schema.file.as_slice() else {
        panic!("expected one file")
    };
    assert_eq!(file.package(), "dispositor.admission.v1");
    assert_eq!(file.syntax(), "proto3");
    let [service] = file.service.as_slice() else {
        panic!("expected one service")
    };
    assert_eq!(service.name(), "Receiver");
    let [method] = service.method.as_slice() else {
        panic!("expected one method")
    };
    assert_eq!(method.name(), "Submit");
    assert!(!method.client_streaming() && !method.server_streaming());
    assert_eq!(
        method.input_type(),
        ".dispositor.admission.v1.SubmitRequest"
    );
    assert_eq!(
        method.output_type(),
        ".dispositor.admission.v1.SubmitResponse"
    );
    let [request, reply] = file.message_type.as_slice() else {
        panic!("expected two messages")
    };
    let fields = |msg: &prost_types::DescriptorProto| {
        msg.field
            .iter()
            .map(|f| (f.name().to_owned(), f.number(), f.r#type()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        fields(request),
        [
            ("event_key".into(), 1, Type::String),
            ("record_id".into(), 2, Type::String),
            ("json_payload".into(), 3, Type::Bytes),
        ]
    );
    assert_eq!(
        fields(reply),
        [
            ("admission_id".into(), 1, Type::String),
            ("event_key".into(), 2, Type::String),
        ]
    );
}
