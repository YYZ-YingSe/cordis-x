use cordis_sdk_core::{
    Failure, Message, MessageContract, Value, json, message,
    typed::{Codec, Walk, check_depth},
};
use std::sync::LazyLock;

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    value: String,
}
impl Walk for Text {
    fn walk(&self, depth: usize) -> Result<(), String> {
        check_depth(depth)?;
        self.value.walk(depth + 1)
    }
}
impl Codec for Text {
    fn contract() -> &'static MessageContract {
        static SHAPE: LazyLock<MessageContract> =
            LazyLock::new(|| MessageContract::standard("google.protobuf.StringValue"));
        &SHAPE
    }
    fn decode(_: Value) -> Result<Self, String> {
        panic!("a custom codec cannot replace boundary validation and conversion")
    }
}

#[test]
fn fixed_terminal_keeps_chain_results_and_validates_replacements() {
    use cordis_sdk_core::{
        Context, FutureResult, LocalFuture, Method, Validation,
        backend::{Backend, Observation, Operation, Reply},
        typed::Middleware,
    };
    use std::{
        any::Any,
        rc::Rc,
        task::{Context as PollContext, Poll, Waker},
    };

    struct Chain(Validation);
    impl Backend for Chain {
        fn validation(&self) -> Validation {
            self.0
        }
        fn submit(&self, operation: Operation) -> LocalFuture<Reply> {
            let ctx = Context::from_backend(Rc::new(Chain(self.0)));
            Box::pin(async move {
                let Operation::Run { args, terminal, .. } = operation else {
                    panic!("expected middleware dispatch");
                };
                let replacement = match args.into_typed::<Text>().unwrap().value.as_str() {
                    "stop" => return Ok(Reply::Message(Message::new(text("early")).unwrap())),
                    "deny" => return Err(cordis_sdk_core::refused("denied", "policy")),
                    "invalid" => Message::from_bytes(Text::contract().clone(), vec![0xff].into()),
                    "unknown" => {
                        Message::from_bytes(Text::contract().clone(), vec![0x78, 1].into())
                    }
                    _ => Message::new(text("rewritten")),
                };
                terminal(ctx, replacement.unwrap())
                    .await
                    .map(Reply::Message)
            })
        }
        fn observe(&self, _: Observation) -> FutureResult {
            panic!("unexpected observation")
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }
    fn text(value: &str) -> Text {
        Text {
            value: value.into(),
        }
    }
    fn ready<T>(future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        match future
            .as_mut()
            .poll(&mut PollContext::from_waker(Waker::noop()))
        {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("test adapter is synchronous"),
        }
    }
    static SIGNATURE: LazyLock<Method> =
        LazyLock::new(|| Method::new(Text::contract().clone(), Text::contract().clone()));
    let request = Middleware::<Text, Text>::new("request", &SIGNATURE);
    let fixed = |policy, value| {
        let ctx = Context::from_backend(Rc::new(Chain(policy)));
        ready(request.run_with_default(&ctx, text(value), text("default")))
    };
    assert_eq!(fixed(Validation::Contract, "go").unwrap(), text("default"));
    assert_eq!(fixed(Validation::Checked, "stop").unwrap(), text("early"));
    assert!(
        matches!(fixed(Validation::Checked, "deny"), Err(Failure::Refused(e)) if e.code == "denied")
    );
    assert!(
        matches!(fixed(Validation::Checked, "invalid"), Err(Failure::Refused(e)) if e.code == "invalid_argument")
    );
    assert_eq!(
        fixed(Validation::Checked, "unknown").unwrap(),
        text("default")
    );
    assert!(
        matches!(fixed(Validation::Audit, "unknown"), Err(Failure::Refused(e)) if e.code == "invalid_argument")
    );
    let ctx = Context::from_backend(Rc::new(Chain(Validation::Contract)));
    let result = ready(request.run(&ctx, text("go"), |_, input| async move { Ok(input) }));
    assert_eq!(result.unwrap(), text("rewritten"));
}

#[test]
fn typed_boundaries_validate_and_convert_even_with_a_custom_codec() {
    let text = "\0\"\\\n中文🦀".repeat(100);
    assert_eq!(
        cordis_sdk_core::json::input::<Text>(json!(text), Text::contract())
            .unwrap()
            .value,
        text
    );
    assert_eq!(
        message::result::<Text>(
            Message::from_json(Text::contract().clone(), &json!(text)).unwrap(),
            Text::contract()
        )
        .unwrap()
        .value,
        text
    );
    for value in [json!(null), json!({"wrong": true}), json!(42)] {
        assert!(
            matches!(cordis_sdk_core::json::input::<Text>(value.clone(), Text::contract()),
            Err(Failure::Refused(e)) if e.code == "invalid_argument" && e.message.starts_with("args: "))
        );
        assert!(
            matches!(cordis_sdk_core::json::message(Text::contract(), &value),
            Err(Failure::Unknown(e)) if e.code == "contract_violation")
        );
    }
}

#[test]
fn contract_identity_and_output_budgets_still_apply() {
    let wrong = MessageContract::standard("google.protobuf.BoolValue");
    assert!(
        matches!(cordis_sdk_core::json::input::<Text>(json!("ok"), &wrong),
        Err(Failure::Refused(e)) if e.code == "invalid_argument" && e.message.contains("mismatch"))
    );
    assert!(
        matches!(message::result::<Text>(Message::new(Text { value: "ok".into() }).unwrap(), &wrong),
        Err(Failure::Unknown(e)) if e.code == "contract_violation" && e.message.contains("mismatch"))
    );
    let large = Message::new(Text {
        value: "\0".repeat(2 * 1024 * 1024),
    })
    .unwrap();
    assert!(
        large
            .validate(cordis_sdk_core::Validation::Contract)
            .is_ok()
    );
    assert!(large.validate(cordis_sdk_core::Validation::Checked).is_ok());
    assert!(large.encode(Some(1024 * 1024)).is_err());
    assert!(large.encode(None).unwrap().len() > 1024 * 1024);
    assert!(large.to_json().is_ok());
}

#[test]
fn foreign_event_results_reject_unknown_tags_and_missing_break_payloads() {
    use cordis_sdk_core::{json::tagged_flow, typed::Flow};
    let shape = MessageContract::standard("google.protobuf.Value");
    for value in [
        json!(null),
        json!({}),
        json!({"kind":"typo"}),
        json!({"kind":"break"}),
        json!({"kind":"continue","value":null}),
        json!({"kind":"break","value":null,"extra":true}),
    ] {
        assert!(matches!(
            tagged_flow(&shape, value),
            Err(Failure::Unknown(_))
        ));
    }
    assert!(matches!(
        tagged_flow(&shape, json!({"kind":"continue"})).unwrap(),
        Flow::Continue
    ));
    let Flow::Break(value) = tagged_flow(&shape, json!({"kind":"break","value":null})).unwrap()
    else {
        panic!("lost Break");
    };
    assert_eq!(value.to_json().unwrap(), json!(null));
}
