//! What the engine takes from a runner, which may be of a newer release: an
//! enum number or a requirement the engine doesn't know fails the job with
//! CONFIG_INVALID, naming it, never a default. Read an enum field's raw
//! number with [`enumeration`], not prost's accessor, which gives the
//! default for a number it doesn't know: clippy.toml disallows those
//! accessors on what the engine receives.

use crate::error::JobError;

/// The names a requires list may give that this engine implements. None
/// yet.
const BEHAVIORS: &[&str] = &[];

/// The enum `E` that `field` holds as `raw`; an error naming `field` if this
/// engine doesn't know the number.
pub fn enumeration<E: TryFrom<i32>>(field: &str, raw: i32) -> Result<E, JobError> {
    E::try_from(raw).map_err(|_| {
        JobError::config(format!(
            "{field} is {raw}, which this release doesn't know: it was written by a newer version"
        ))
    })
}

/// An error naming the entries of `names` this engine doesn't implement,
/// which `what` lists; none if it implements every one.
pub fn requires(what: &str, names: &[String]) -> Result<(), String> {
    requires_of(what, names, BEHAVIORS)
}

fn requires_of(what: &str, names: &[String], implemented: &[&str]) -> Result<(), String> {
    let mut unknown: Vec<String> = Vec::new();
    for n in names {
        let quoted = format!("{n:?}");
        if !implemented.contains(&n.as_str()) && !unknown.contains(&quoted) {
            unknown.push(quoted);
        }
    }
    match unknown.is_empty() {
        true => Ok(()),
        false => Err(format!(
            "{what} requires {}, which this release doesn't know: it was written by a newer version",
            unknown.join(", ")
        )),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use openetl_proto::connector::v1::ErrorCode;
    use openetl_proto::engine::v1::SchemaPolicy;

    #[test]
    fn an_enum_number_the_engine_doesnt_know_is_refused() {
        let known: SchemaPolicy = enumeration("schema_policy", SchemaPolicy::Block as i32).unwrap();
        assert_eq!(known, SchemaPolicy::Block);
        let e = enumeration::<SchemaPolicy>("schema_policy", 999).unwrap_err();
        assert_eq!(e.code, ErrorCode::ConfigInvalid);
        assert!(e.message.contains("schema_policy is 999"), "{}", e.message);
        assert!(e.message.contains("newer version"), "{}", e.message);
    }

    /// Every enum field of what the engine receives has its lenient accessor
    /// disallowed in clippy.toml, so the engine reads it with
    /// [`enumeration`]. A field of the connector protocol's ErrorCode is
    /// left out: the engine sends errors, and reads none.
    #[test]
    fn clippy_disallows_every_lenient_accessor_the_engine_could_read() {
        use prost::Message as _;
        use prost_types::{DescriptorProto, FileDescriptorSet, field_descriptor_proto::Type};
        use std::collections::HashMap;

        let set = FileDescriptorSet::decode(openetl_proto::DESCRIPTORS).unwrap();
        let mut messages: HashMap<String, (String, &DescriptorProto)> = HashMap::new();
        fn add<'a>(
            out: &mut HashMap<String, (String, &'a DescriptorProto)>,
            scope: &str,
            module: &str,
            ms: &'a [DescriptorProto],
        ) {
            for m in ms {
                let name = format!("{scope}.{}", m.name());
                out.insert(name.clone(), (format!("{module}::{}", m.name()), m));
                let nested = format!("{module}::{}", snake(m.name()));
                add(out, &name, &nested, &m.nested_type);
            }
        }
        fn snake(name: &str) -> String {
            let mut out = String::new();
            for (i, c) in name.chars().enumerate() {
                if c.is_uppercase() && i > 0 {
                    out.push('_');
                }
                out.extend(c.to_lowercase());
            }
            out
        }
        for f in &set.file {
            let module = f
                .package()
                .replace("openetl.", "openetl_proto::")
                .replace('.', "::");
            add(
                &mut messages,
                &format!(".{}", f.package()),
                &module,
                &f.message_type,
            );
        }
        let received = [
            "StartJobRequest",
            "SchemasRequest",
            "EventsRequest",
            "StopRequest",
            "Hello",
            "Rows",
            "Barrier",
            "SchemaChange",
            "EndOfStream",
            "Split",
            "Watermark",
            "MeshHello",
            "Route",
        ];
        let clippy = include_str!("../../../clippy.toml");
        let mut seen = Vec::new();
        let mut checked = Vec::new();
        let mut todo: Vec<String> = received
            .iter()
            .map(|m| format!(".openetl.engine.v1.{m}"))
            .collect();
        while let Some(name) = todo.pop() {
            if seen.contains(&name) {
                continue;
            }
            seen.push(name.clone());
            let (path, m) = messages.get(&name).unwrap_or_else(|| panic!("no {name}"));
            // A map's enum values have no accessor.
            let entry = m.options.as_ref().is_some_and(|o| o.map_entry());
            for f in &m.field {
                match f.r#type() {
                    Type::Enum if !entry && f.type_name() != ".openetl.connector.v1.ErrorCode" => {
                        let accessor = format!(r#"path = "{path}::{}""#, f.name());
                        assert!(
                            clippy.contains(&accessor),
                            "clippy.toml doesn't disallow {path}::{}, which gives the default for a number it doesn't know",
                            f.name()
                        );
                        checked.push(accessor);
                    }
                    Type::Message if !f.type_name().starts_with(".google.") => {
                        todo.push(f.type_name().to_owned());
                    }
                    _ => {}
                }
            }
        }
        assert!(
            checked
                .iter()
                .any(|a| a.contains("StartJobRequest::schema_policy"))
                && checked.iter().any(|a| a.contains("HoldCause::kind")),
            "{checked:?}"
        );
    }

    #[test]
    fn a_requirement_the_engine_doesnt_know_is_refused() {
        requires("the job", &[]).unwrap();
        let names = ["x".to_owned(), "y".to_owned(), "x".to_owned()];
        let e = requires("the job", &names).unwrap_err();
        assert!(e.contains(r#"the job requires "x", "y", which"#), "{e}");
        requires_of("the job", &names[..1], &["x"]).unwrap();
        let e = requires_of("the job", &names[..2], &["x"]).unwrap_err();
        assert!(e.contains(r#"requires "y","#), "{e}");
    }
}
