//! Generated control paths execute through real process transports and Runtime ownership.
use cordis_host::{EventBinding, FactoryBinding, MiddlewareBinding, ProvisionBinding};
use cordis_portable_example::workflows::generated::{WorkflowClient, WorkflowControls};
use cordis_remote::{Endpoint, ProcessSpec, RemoteService};
use cordis_sdk as rt;
use cordis_sdk_core::{self as sdk, json};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

fn root() -> PathBuf {
    dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap()
}

#[tokio::test]
async fn generated_references_share_schema_and_close_independently() {
    use cordis_example_contracts::references::{CounterClient, DirectoryClient};
    use cordis_host::{Body, reference};
    for endpoint in [Endpoint::Ipc, Endpoint::Http] {
        let runtime = rt::Runtime::new();
        let mut spec = ProcessSpec::new("node");
        spec.args.push(
            root()
                .join("sdk/typescript/examples/references.ts")
                .to_string_lossy()
                .into_owned(),
        );
        spec.session.endpoint = endpoint;
        if matches!(endpoint, Endpoint::Ipc) {
            spec.args.push("--stdio-only".into());
        }
        let service = rt::Service::<RemoteService>::new("example.objects", "1")
            .with_descriptor(sdk::Descriptor::new(DirectoryClient::interface()).unwrap());
        let provider = runtime.install(spec.plugin("objects", &service)).unwrap();
        provider.ready().await.unwrap();
        let consumer = runtime
            .install(
                rt::Plugin::new("consumer", {
                    let service = service.clone();
                    move |ctx| {
                        let service = service.clone();
                        async move {
                            let handle = ctx.dependency(&service)?;
                            let get = || {
                                handle.call(|s, ctx| {
                                    Box::pin(async move {
                                        s.invoke_json(&ctx, "get", json!({}))
                                            .await
                                            .map_err(Into::into)
                                    })
                                })
                            };
                            let a = get().await?;
                            let b = get().await?;
                            let a = a["key"].as_str().unwrap();
                            let b = b["key"].as_str().unwrap();
                            assert_ne!(a, b);
                            let descriptor = CounterClient::descriptor();
                            let call = |key: &str| {
                                let key = key.to_owned();
                                let ctx = ctx.clone();
                                let descriptor = descriptor.clone();
                                async move {
                                    // Int64 with optional sint64 value = 1.
                                    reference::invoke(
                                        &ctx,
                                        &key,
                                        descriptor.digest(),
                                        "add",
                                        Body::from_bytes(vec![8, 2].into()),
                                    )
                                    .await
                                }
                            };
                            assert_eq!(
                                call(a).await.unwrap().into_bytes().unwrap().as_ref(),
                                &[8, 2]
                            );
                            assert_eq!(
                                call(a).await.unwrap().into_bytes().unwrap().as_ref(),
                                &[8, 4]
                            );
                            reference::dispose(&ctx, a).await.unwrap();
                            assert!(call(a).await.is_err());
                            assert_eq!(
                                call(b).await.unwrap().into_bytes().unwrap().as_ref(),
                                &[8, 2]
                            );
                            reference::dispose(&ctx, b).await.unwrap();
                            Ok(())
                        }
                    }
                })
                .requires(&service),
            )
            .unwrap();
        consumer.ready().await.unwrap();
        consumer.dispose().await.unwrap();
        provider.dispose().await.unwrap();
        runtime.shutdown().await.unwrap();
    }
}
fn build(language: &str) -> PathBuf {
    let root = root();
    if language == "cpp" {
        cordis_test_contracts::native::build(&["cordis_workflows"]);
    } else if language == "rust" {
        let output = Command::new(env!("CARGO"))
            .args([
                "build",
                "--offline",
                "--locked",
                "-p",
                "cordis-sdk-process",
                "--example",
                "process_workflows",
            ])
            .current_dir(&root)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    root
}
async fn scenario(root: &Path, language: &str, endpoint: Endpoint, validation: sdk::Validation) {
    let runtime = rt::Runtime::new();
    let settings = rt::Service::<cordis_host::Body>::new("example.settings", "1");
    let created = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let factory = FactoryBinding::new("worker", {
        let created = created.clone();
        let closed = closed.clone();
        move |config| {
            WorkflowControls::worker()
                .with_validation(validation)
                .build(config.into_message(<cordis_portable_example::workflows::generated::data::workflows::WorkerConfig as sdk::typed::Codec>::contract()).map_err(|e| sdk::refused("invalid_argument", e))?, |config| {
                    if config.label.as_deref() == Some("reject") {
                        return Err(sdk::error("invalid_worker", "rejected by factory"));
                    }
                    created.fetch_add(1, Ordering::SeqCst);
                    let closed = closed.clone();
                    Ok(rt::Plugin::new(config.label.unwrap(), move |ctx| {
                        let closed = closed.clone();
                        async move {
                            ctx.defer("child", move |_| async move {
                                closed.fetch_add(1, Ordering::SeqCst);
                                Ok(())
                            })?;
                            Ok(())
                        }
                    }))
                })
                .map_err(Into::into)
        }
    });
    let mut spec = match language {
        "rust" => ProcessSpec::new(root.join(format!(
            "target/debug/examples/process_workflows{}",
            std::env::consts::EXE_SUFFIX
        ))),
        "cpp" => ProcessSpec::new(
            Path::new(cordis_example_contracts::NATIVE_BIN).join("cordis_workflows"),
        ),
        "typescript" => {
            let mut spec = ProcessSpec::new("node");
            spec.args.push(
                root.join("sdk/typescript/examples/workflows.ts")
                    .to_string_lossy()
                    .into_owned(),
            );
            spec
        }
        _ => unreachable!(),
    }
    .event(EventBinding::new(
        "tick",
        &rt::Event::new("example.tick", "1"),
    ))
    .middleware(MiddlewareBinding::new(
        "request",
        &rt::Middleware::new("example.request", "1"),
    ))
    .factory(factory)
    .provision(ProvisionBinding::new("settings", &settings));
    spec.session.bindings.validation = validation;
    spec.session.endpoint = endpoint;
    if matches!(endpoint, Endpoint::Ipc) {
        spec.args.push("--stdio-only".into());
    }
    let service = rt::Service::<RemoteService>::new("example.workflow", "1")
        .with_descriptor(sdk::Descriptor::new(WorkflowClient::interface()).unwrap());
    let provider = runtime.install(spec.plugin("workflow", &service)).unwrap();
    provider.ready().await.unwrap();
    let saved = Arc::new(Mutex::new(None));
    let owner = runtime
        .install(
            rt::Plugin::new("consumer", {
                let saved = saved.clone();
                let service = service.clone();
                let settings = settings.clone();
                move |ctx| {
                    let saved = saved.clone();
                    let service = service.clone();
                    let settings = settings.clone();
                    async move {
                        let config = ctx
                            .dependency(&settings)?
                            .with(|value, _| Ok(value.clone()))?;
                        assert_eq!(
                            WorkflowControls::settings()
                                .with_validation(validation)
                                .decode(config.into_message(<cordis_portable_example::workflows::generated::data::workflows::Settings as sdk::typed::Codec>::contract()).unwrap())
                                .unwrap()
                                .answer,
                            Some(42)
                        );
                        *saved.lock().unwrap() = Some(ctx.dependency(&service)?);
                        Ok(())
                    }
                }
            })
            .requires(&service)
            .requires(&settings),
        )
        .unwrap();
    owner.ready().await.unwrap();
    let handle: rt::ServiceHandle<RemoteService> = saved.lock().unwrap().take().unwrap();
    for (method, args, expected) in [
        ("run", json!({"value":"5"}), json!({"value":"15"})),
        ("run", json!({"value":"0"}), json!({"value":"100"})),
        (
            "serial",
            json!({"value":"5"}),
            json!({"stopped":{"value":"6"}}),
        ),
        ("serial", json!({"value":"-1"}), json!({"continued":{}})),
        (
            "parallel",
            json!({"value":"5"}),
            json!({"values":[{"stopped":{"value":"6"}}]}),
        ),
        ("spawn_worker", json!({"label":"owned-child"}), json!({})),
    ] {
        let result = handle
            .call(move |s, ctx| {
                Box::pin(async move { s.invoke_json(&ctx, method, args).await.map_err(Into::into) })
            })
            .await
            .unwrap();
        assert_eq!(result, expected, "{language} {endpoint:?} {method}");
    }
    for (method, args, code) in [
        ("run", json!({"value":"9223372036854775807"}), "overflow"),
        ("serial", json!({"value":"9223372036854775807"}), "overflow"),
        ("spawn_worker", json!({"label":"reject"}), "invalid_worker"),
    ] {
        let error = handle
            .call(move |s, ctx| {
                Box::pin(async move { Ok(s.invoke_json(&ctx, method, args).await.unwrap_err()) })
            })
            .await
            .unwrap();
        assert!(
            matches!(&error,cordis_remote::Error::Remote{code:c,..} if c==code),
            "{language} {method}: {error:?}"
        );
    }
    assert_eq!(created.load(Ordering::SeqCst), 1);
    owner.dispose().await.unwrap();
    assert_eq!(closed.load(Ordering::SeqCst), 1);
    provider.dispose().await.unwrap();
    runtime.shutdown().await.unwrap();
}
async fn transports(language: &str) {
    let root = build(language);
    for validation in [
        sdk::Validation::Contract,
        sdk::Validation::Checked,
        sdk::Validation::Audit,
    ] {
        for endpoint in [Endpoint::Ipc, Endpoint::Http] {
            eprintln!("controls: {language} {endpoint:?} {validation:?}");
            tokio::time::timeout(
                std::time::Duration::from_secs(60),
                scenario(&root, language, endpoint, validation),
            )
            .await
            .expect("control scenario deadline");
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_controls_rust() {
    transports("rust").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_controls_typescript() {
    transports("typescript").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg(unix)] // The C++ process adapter uses POSIX I/O; Rust/TypeScript run on Windows too.
async fn generated_controls_cpp() {
    transports("cpp").await;
}
