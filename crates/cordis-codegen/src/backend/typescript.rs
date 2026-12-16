use super::{
    Backend, Operation, Plan, Service, Shape,
    plan::{Writer, dependencies},
};
use crate::{
    Module, Result,
    output::Files,
    symbols::{Case, ident, json as lit},
};
pub struct Typescript {
    pub sdk: String,
}
/// Only descriptor strings are interned. Generated object literals still allocate
/// independent maps and arrays for every consumer, including service exports.
#[derive(Default)]
struct Literals {
    descriptors: std::collections::BTreeMap<String, usize>,
}

impl Literals {
    fn value(&mut self, value: &impl serde::Serialize) -> String {
        self.expression(&serde_json::to_value(value).expect("portable binding"))
    }

    fn expression(&mut self, value: &serde_json::Value) -> String {
        use serde_json::Value;
        match value {
            Value::Array(values) => {
                let items = values
                    .iter()
                    .map(|v| self.expression(v))
                    .collect::<Vec<_>>();
                format!("[{}]", items.join(","))
            }
            Value::Object(fields) => {
                let entries = fields
                    .iter()
                    .map(|(key, v)| {
                        if key == "descriptor"
                            && fields.contains_key("message")
                            && let Some(text) = v.as_str()
                        {
                            let next = self.descriptors.len();
                            let index = self.descriptors.entry(text.to_owned()).or_insert(next);
                            return format!("descriptor: __cordisDescriptors[{index}]!");
                        }
                        // A literal __proto__ changes an object's prototype. Computed
                        // keys have the ordinary own-property semantics of JSON.
                        let name = if key == "__proto__" {
                            "[\"__proto__\"]".into()
                        } else {
                            lit(key)
                        };
                        format!("{name}:{}", self.expression(v))
                    })
                    .collect::<Vec<_>>();
                format!("{{{}}}", entries.join(","))
            }
            _ => value.to_string(),
        }
    }

    fn emit(self, w: &mut Writer) {
        if self.descriptors.is_empty() {
            return;
        }
        let mut table = vec![String::new(); self.descriptors.len()];
        for (text, index) in self.descriptors {
            table[index] = text;
        }
        w.line(format!(
            "const __cordisDescriptors: readonly string[] = {};",
            serde_json::to_string(&table).expect("descriptor strings")
        ));
    }
}
fn ty(s: &Shape) -> String {
    format!(
        "import(\"@bufbuild/protobuf\").MessageShape<typeof {}>",
        s.schema
    )
}

fn call_type(s: &Shape) -> String {
    s.reference
        .as_ref()
        .map(|p| format!("{p}Client"))
        .unwrap_or_else(|| ty(s))
}
fn from_wire(s: &Shape, v: &str) -> String {
    s.reference
        .as_ref()
        .map(|p| format!("{p}Client.fromReference({v})"))
        .unwrap_or_else(|| v.into())
}
fn to_wire(s: &Shape, v: &str) -> String {
    if s.reference.is_some() {
        format!("({v}).reference()")
    } else {
        v.into()
    }
}
fn codec(s: &Shape) -> String {
    format!("sdk.typed.protobuf({})", s.schema)
}

fn error_type(w: &mut Writer, p: &str, errors: &std::collections::BTreeSet<String>) {
    if errors.is_empty() {
        return;
    }
    let codes = if errors.contains("*") {
        "string".into()
    } else {
        errors
            .iter()
            .map(|e| lit(e))
            .collect::<Vec<_>>()
            .join(" | ")
    };
    w.line(format!("export class {p}Error extends sdk.RpcError {{ constructor(code: {codes}, message: string) {{ super(code, message); }} }}"));
}
fn operation_descriptor(w: &mut Writer, literals: &mut Literals, o: &Operation) {
    w.line(format!(
        "const {}Signature: sdk.MethodContract = {};",
        o.prefix,
        literals.value(&o.signature)
    ));
    error_type(w, &o.prefix, &o.signature.errors);
}
fn signature(w: &mut Writer, o: &Operation) {
    w.line(format!(
        "{}(ctx: sdk.Context, {}args: {}): Promise<{}>;",
        o.name,
        if o.wire.is_none() {
            "method: string, "
        } else {
            ""
        },
        call_type(&o.args),
        call_type(&o.result)
    ));
}
fn client_method(w: &mut Writer, o: &Operation, resource: bool) {
    let p = &o.prefix;
    w.open(format!(
        "async {}(ctx: sdk.Context, {}args: {}): Promise<{}> {{",
        o.name,
        if o.wire.is_none() {
            "method: string, "
        } else {
            ""
        },
        call_type(&o.args),
        call_type(&o.result)
    ));
    w.line(format!(
        "const encoded = sdk.typed.argument({}, {p}Signature.args, {}, ctx.validation);",
        to_wire(&o.args, "args"),
        codec(&o.args)
    ));
    let method = o.wire.as_deref().map(lit).unwrap_or("method".into());
    let call = if resource {
        format!("this.handle.invoke(ctx, {method}, encoded)")
    } else {
        format!("ctx.invoke(this.dependency, {method}, encoded)")
    };
    w.line(format!(
        "const result = await sdk.typed.checked({p}Signature.errors, async () => {call});"
    ));
    w.line(format!(
        "const decoded = sdk.typed.result(result, {p}Signature.result, {}, ctx.validation);",
        codec(&o.result)
    ));
    w.line(format!("return {};", from_wire(&o.result, "decoded")));
    w.close("}");
}
fn dispatch(w: &mut Writer, methods: &[Operation], server: &str) {
    for o in methods {
        let p = &o.prefix;
        if let Some(m) = &o.wire {
            w.open(format!("if (method === {}) {{", lit(m)));
        } else {
            w.open("{");
        }
        w.line(format!(
            "const decoded = sdk.typed.input(args, {p}Signature.args, {}, ctx.validation, {server});",
            codec(&o.args)
        ));
        w.line(format!("const result = await sdk.typed.checked({p}Signature.errors, async () => {server}.{}(ctx, {}{}));",o.name,if o.wire.is_none(){"method, "}else{""},from_wire(&o.args,"decoded")));
        w.line(format!(
            "return sdk.typed.output({}, {p}Signature.result, {}, ctx.validation);",
            to_wire(&o.result, "result"),
            codec(&o.result)
        ));
        w.close("}");
    }
    if !methods.iter().any(|o| o.wire.is_none()) {
        w.line("throw new sdk.Refusal('unknown_method', method);");
    }
}
fn object_interface(
    w: &mut Writer,
    literals: &mut Literals,
    object: &super::plan::ObjectInterface,
) {
    let p = &object.prefix;
    for o in &object.methods {
        operation_descriptor(w, literals, o);
    }
    w.open(format!("export interface {p}Server {{"));
    for o in &object.methods {
        signature(w, o);
    }
    w.line("close(ctx: sdk.Context): Promise<void>;");
    w.close("}");
    w.open(format!("class {p}Object implements sdk.ReferenceObject {{"));
    w.line("readonly typedDispatch = true as const;");
    w.line(format!(
        "private readonly server: {p}Server;\nconstructor(server: {p}Server) {{ this.server = server; }}"
    ));
    w.open("async invoke(method: string, args: sdk.Message, ctx?: sdk.Context): Promise<sdk.Message> {");
    w.line("if (!ctx) throw new sdk.Refusal('closed', 'reference requires a live caller');");
    dispatch(w, &object.methods, "this.server");
    w.close("}");
    w.line("async close(ctx?: sdk.Context): Promise<void> { if (!ctx) throw new sdk.Refusal('closed', 'reference requires cleanup authority'); await this.server.close(ctx); }");
    w.close("}");
    w.line(
        "/** A host-lifetime object reference; serializing its DTO does not make it durable. */",
    );
    w.open(format!("export class {p}Client {{"));
    w.line("private readonly handle: sdk.InterfaceRef;");
    w.line("private constructor(handle: sdk.InterfaceRef) { this.handle = handle; }");
    w.line(format!(
        "static #definition?: sdk.Interface;\nstatic descriptor(): sdk.Interface {{ return {p}Client.#definition ??= sdk.typed.prepareInterface({}); }}",
        literals.value(&cordis_contract::portable::encode(&object.descriptor))
    ));
    w.line(format!("static fromReference(value: {}) : {p}Client {{ return new {p}Client(new sdk.InterfaceRef(value.key, {})); }}",ty(&object.reference),lit(object.descriptor.digest())));
    w.line(format!(
        "reference(): {} {{ return create({}, {{key: this.handle.key}}); }}",
        ty(&object.reference),
        object.reference.schema
    ));
    w.line(format!("static async export(ctx: sdk.Context, server: {p}Server): Promise<{p}Client> {{ return new {p}Client(await sdk.InterfaceRef.export(ctx, this.descriptor(), {}, new {p}Object(server))); }}",lit(object.descriptor.digest())));
    for o in &object.methods {
        client_method(w, o, true);
    }
    w.line("async dispose(ctx: sdk.Context): Promise<void> { await this.handle.dispose(ctx); }");
    w.close("}");
}
fn service(w: &mut Writer, literals: &mut Literals, module: &Module, s: &Service) {
    let p = &s.prefix;
    let model = &module.services()[&s.key];
    controls(w, literals, s);
    for r in &s.resources {
        let rp = &r.prefix;
        w.line(format!(
            "const {rp}Signature: sdk.ResourceContract = {};",
            literals.value(&r.contract)
        ));
        error_type(w, rp, &r.contract.errors);
        for o in &r.methods {
            operation_descriptor(w, literals, o);
        }
        w.open(format!("export interface {rp}Server {{"));
        for o in &r.methods {
            signature(w, o);
        }
        w.line("close(ctx: sdk.Context): Promise<void>;");
        w.close("}");
        w.open(format!(
            "export class {rp}Export implements sdk.Resource {{"
        ));
        w.line(format!("private readonly server: {rp}Server;"));
        w.line(format!("constructor(server: {rp}Server) {{ if (!server) throw new Error('null resource implementation'); this.server = server; }}"));
        w.open("async invoke(method: string, args: sdk.Message, ctx?: sdk.Context): Promise<sdk.Message> {");
        w.line("if (!ctx) throw new sdk.Refusal('missing_context', 'resource call requires a current Context');");
        dispatch(w, &r.methods, "this.server");
        w.close("}");
        w.line("async close(ctx?: sdk.Context): Promise<void> { if (!ctx) throw new sdk.Refusal('missing_context', 'resource cleanup requires a current Context'); await this.server.close(ctx); }");
        w.close("}");
        w.open(format!("export class {rp}Client {{"));
        w.line("private readonly handle: sdk.ResourceHandle;");
        w.line("constructor(handle: sdk.ResourceHandle) { this.handle = handle; }");
        for o in &r.methods {
            client_method(w, o, true);
        }
        w.line(
            "async dispose(ctx: sdk.Context): Promise<void> { await this.handle.dispose(ctx); }",
        );
        w.close("}");
    }
    for o in &s.methods {
        operation_descriptor(w, literals, o);
    }
    w.open(format!("export interface {p}Server {{"));
    w.line("activate?(ctx: sdk.Context): Promise<void>;");
    w.line("deactivate?(ctx: sdk.Context): Promise<void>;");
    for o in &s.methods {
        signature(w, o);
    }
    for r in &s.resources {
        w.line(format!(
            "{}(ctx: sdk.Context, {}args: {}): Promise<{}Server>;",
            r.name,
            if r.wire.is_none() {
                "kind: string, "
            } else {
                ""
            },
            ty(&r.args),
            r.prefix
        ));
    }
    w.close("}");
    w.open(format!("export function {p}Export(create: (config: {}) => {p}Server | Promise<{p}Server>, config: sdk.Value): sdk.Service {{",ty(&s.config)));
    w.line(format!(
        "const decoded = sdk.typed.jsonInput(config, {}, {});",
        literals.value(&model.config),
        codec(&s.config)
    ));
    w.line(format!("let server: {p}Server | undefined;"));
    w.line(format!("const current = (): {p}Server => {{ if (!server) throw new sdk.Refusal('inactive', 'service has not been activated'); return server; }};"));
    w.open("return {");
    w.line("typedDispatch: true,");
    w.line(format!("interface: {p}Client.interface(),"));
    let bindings = model.bindings();
    w.line(format!("events: {},", literals.value(&bindings["events"])));
    w.line(format!(
        "middleware: {},",
        literals.value(&bindings["middleware"])
    ));
    w.line(format!("composition: {},", literals.value(&serde_json::json!({"factories":bindings["factories"], "provisions":bindings["provisions"]}))));
    w.line(format!(
        "contract: {},",
        literals.value(&serde_json::json!({"name":model.name,"revision":model.revision}))
    ));
    let deps: std::collections::BTreeMap<_, _> = model
        .dependencies
        .values()
        .map(|key| {
            let d = &module.services()[key];
            (&d.name, &d.revision)
        })
        .collect();
    w.line(format!("dependencies: {},", literals.value(&deps)));
    w.line(format!(
        "dependencyInterfaces: {},",
        literals.value(&dependencies(module, s))
    ));
    w.line("async activate(ctx) { if (server) throw new sdk.Refusal('already_active', 'service is already active'); server = await create(decoded); if (!server) throw new Error('null service implementation'); await server.activate?.(ctx); },");
    w.line("async deactivate(ctx) { await server?.deactivate?.(ctx); },");
    w.open("async invoke(method, args, ctx) {");
    w.line("const server = current();");
    dispatch(w, &s.methods, "server");
    w.close("},");
    if !s.resources.is_empty() {
        w.open("async acquire(kind, args, ctx) {");
        w.line("const server = current();");
        for r in &s.resources {
            let rp = &r.prefix;
            if let Some(k) = &r.wire {
                w.open(format!("if (kind === {}) {{", lit(k)));
            } else {
                w.open("{");
            }
            w.line(format!(
                "const decoded = sdk.typed.input(args, {rp}Signature.args, {}, ctx.validation, server);",
                codec(&r.args)
            ));
            w.line(format!("const object = await sdk.typed.checked({rp}Signature.errors, async () => server.{}(ctx, {}decoded));",r.name,if r.wire.is_none(){"kind, "}else{""}));
            w.line(format!("return new {rp}Export(object);"));
            w.close("}");
        }
        if !s.resources.iter().any(|r| r.wire.is_none()) {
            w.line("throw new sdk.Refusal('unknown_resource_kind', kind);");
        }
        w.close("},");
    }
    w.close("};");
    w.close("}");
    w.open(format!("export class {p}Client {{"));
    w.line("/** Public identity comes from the contract, not a consumer-maintained mapping. */");
    w.line(format!(
        "static contract(): {{ name: string; revision: string }} {{ return {}; }}",
        literals.value(&serde_json::json!({"name":model.name,"revision":model.revision}))
    ));
    w.line(format!(
        "private readonly dependency = {};",
        lit(&model.name)
    ));
    w.line(format!(
        "static interface(): sdk.Interface {{ return {}; }}",
        literals.value(&cordis_contract::portable::encode(&model.descriptor))
    ));
    for o in &s.methods {
        client_method(w, o, false);
    }
    for r in &s.resources {
        let rp = &r.prefix;
        w.open(format!(
            "async {}(ctx: sdk.Context, {}args: {}): Promise<{rp}Client> {{",
            r.name,
            if r.wire.is_none() {
                "kind: string, "
            } else {
                ""
            },
            ty(&r.args)
        ));
        w.line(format!(
            "const encoded = sdk.typed.argument(args, {rp}Signature.args, {}, ctx.validation);",
            codec(&r.args)
        ));
        w.line(format!("const handle = await sdk.typed.checked({rp}Signature.errors, async () => ctx.acquire(this.dependency, {}, encoded));",r.wire.as_deref().map(lit).unwrap_or("kind".into())));
        w.line(format!("return new {rp}Client(handle);"));
        w.close("}");
    }
    w.close("}");
    w.open(format!("export class {p}Dependencies {{"));
    for (alias, target) in &model.dependencies {
        let tp = ident(target, Case::Type);
        w.line(format!(
            "static {}(): {tp}Client {{ return new {tp}Client(); }}",
            ident(alias, Case::Member)
        ));
    }
    w.close("}");
}
fn controls(w: &mut Writer, literals: &mut Literals, service: &Service) {
    use cordis_contract::Control;
    for control in &service.controls {
        let signature = match &control.contract {
            Control::Event { listener, .. }
            | Control::Middleware {
                handler: listener, ..
            } => {
                error_type(w, &control.prefix, &listener.errors);
                literals.value(listener)
            }
            Control::Factory { errors, .. } => {
                error_type(w, &control.prefix, errors);
                literals.value(&control.contract)
            }
            Control::Provision { value: shape, .. } => literals.value(shape),
        };
        w.line(format!("const {}Signature = {signature};", control.prefix));
    }
    w.open(format!("export class {}Controls {{", service.prefix));
    for control in &service.controls {
        let p = &control.prefix;
        let alias = lit(&control.wire);
        let codec = codec(&control.args);
        let expression = match &control.contract {
            Control::Event { .. } | Control::Middleware { .. } => {
                let kind = if matches!(&control.contract, Control::Event { .. }) {
                    "Event"
                } else {
                    "Middleware"
                };
                format!(
                    "new sdk.typed.{kind}({alias}, {p}Signature, {codec}, {})",
                    self::codec(control.result.as_ref().unwrap())
                )
            }
            Control::Factory { .. } => format!(
                "new sdk.typed.Factory({alias}, {p}Signature.config, {p}Signature.errors, {codec})"
            ),
            Control::Provision { .. } => {
                format!("new sdk.typed.Provision({alias}, {p}Signature, {codec})")
            }
        };
        w.line(format!(
            "static {}() {{ return {expression}; }}",
            control.name
        ));
    }
    w.close("}");
}
impl Backend for Typescript {
    fn name(&self) -> &'static str {
        "typescript"
    }
    fn generate(&self, module: &Module, plan: &Plan) -> Result<Files> {
        let mut w = Writer::default();
        w.line("// @generated by cordis-codegen. Edit the contract source and regenerate.");
        w.line(format!("import * as sdk from {};", lit(&self.sdk)));
        if !plan.references.is_empty() {
            w.line("import { create } from '@bufbuild/protobuf';");
        }
        let mut standard = std::collections::BTreeSet::new();
        for m in &plan.messages {
            if m.file.starts_with("google/protobuf/") && standard.insert(&m.file) {
                let alias = m.ts.split('.').next().unwrap();
                w.line(format!(
                    "import * as {alias} from '@bufbuild/protobuf/wkt';"
                ));
            }
        }
        for file in &module.files {
            let stem = file.trim_end_matches(".proto");
            let alias = format!("pb_{}", stem.replace(['/', '-', '.'], "_"));
            w.line(format!(
                "import * as {alias} from \"./proto/{stem}_pb.ts\";"
            ));
            w.line(format!("export {{ {alias} }};"));
        }
        let mut literals = Literals::default();
        let mut body = Writer::default();
        for object in &plan.references {
            object_interface(&mut body, &mut literals, object);
        }
        for s in &plan.services {
            service(&mut body, &mut literals, module, s);
        }
        literals.emit(&mut w);
        let mut files = Files::default();
        files.add("typescript/module.ts", w.finish() + &body.finish())?;
        Ok(files)
    }
}
