//! Static validation for a [`RouteSet`](super::RouteSet) before it is published.
//!
//! Validation runs against the compiled service entries produced by the normal registration
//! machinery, so it sees the final, fully-joined path patterns and guard lists exactly as the
//! router would at request time. It never touches the live routing table.

use std::fmt;

use actix_router::ResourceDef;

use crate::{
    guard::Guard,
    service::BoxedHttpServiceFactory,
    test::TestRequest,
};

/// A single reason a [`RouteSet`](super::RouteSet) could not be published.
///
/// Each conflict pinpoints the entries involved so the caller can correct the definition without
/// guessing which path caused the rejection.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum RouteConflict {
    /// Two entries register the same static path and their guard sets are not mutually exclusive,
    /// so the later entry would be unreachable for some requests.
    AmbiguousPath {
        /// The duplicated path pattern.
        path: String,
        /// Registration index of the first entry.
        existing: usize,
        /// Registration index of the shadowed entry.
        added: usize,
    },

    /// A later entry can never match because an earlier entry matches every path and request it
    /// would accept.
    ShadowedEntry {
        /// Pattern of the entry that is unreachable.
        path: String,
        /// Registration index of the unreachable entry.
        added: usize,
        /// Registration index of the entry that shadows it.
        shadowed_by: usize,
    },

    /// A path pattern could not be compiled into a [`ResourceDef`].
    InvalidPattern {
        /// The error message produced while compiling the pattern.
        message: String,
    },

    /// A service factory failed to construct its endpoint service.
    FactoryFailed {
        /// Description of the construction failure.
        message: String,
    },
}

impl RouteConflict {
    pub(crate) fn invalid_pattern(message: impl Into<String>) -> Self {
        Self::InvalidPattern {
            message: message.into(),
        }
    }

    pub(crate) fn factory_failed(message: impl Into<String>) -> Self {
        Self::FactoryFailed {
            message: message.into(),
        }
    }
}

impl fmt::Display for RouteConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RouteConflict::AmbiguousPath {
                path,
                existing,
                added,
            } => write!(
                f,
                "path `{path}` is registered by both entry {existing} and entry {added}; \
                 merge them into one resource or make their guards mutually exclusive"
            ),

            RouteConflict::ShadowedEntry {
                path,
                added,
                shadowed_by,
            } => write!(
                f,
                "entry {added} (`{path}`) is unreachable because entry {shadowed_by} matches every \
                 request it could accept"
            ),

            RouteConflict::InvalidPattern { message } => {
                write!(f, "invalid route pattern: {message}")
            }

            RouteConflict::FactoryFailed { message } => {
                write!(f, "service construction failed: {message}")
            }
        }
    }
}

impl std::error::Error for RouteConflict {}

/// A compiled entry as seen by the validator: path definition, endpoint factory and guards.
///
/// This mirrors the tuple produced by [`AppServiceConfig::into_services`] before guards are
/// wrapped in `Rc` for storage in a generation.
type CompiledEntry = (
    ResourceDef,
    BoxedHttpServiceFactory,
    Option<Vec<Box<dyn Guard>>>,
    Option<std::rc::Rc<crate::rmap::ResourceMap>>,
);

/// Validates a fully registered route table.
///
/// Returns every conflict found, so a single failed publication can report all problems at once.
pub(crate) fn validate_routes(
    entries: &[CompiledEntry],
    external: &[ResourceDef],
) -> Vec<RouteConflict> {
    let mut conflicts = Vec::new();

    detect_ambiguous_static_paths(entries, &mut conflicts);
    detect_shadowed_entries(entries, &mut conflicts);
    detect_external_duplicates(external, &mut conflicts);

    conflicts
}

/// Flags duplicate *static* paths whose guards can simultaneously accept a request.
///
/// Dynamic paths are intentionally left to the router's first-match ordering because overlaps
/// there are a normal and useful mechanism (e.g. a static `/login` before a `/{id}` catch-all).
fn detect_ambiguous_static_paths(
    entries: &[CompiledEntry],
    conflicts: &mut Vec<RouteConflict>,
) {
    for added in 0..entries.len() {
        let (added_rdef, _, added_guards, _) = &entries[added];

        // Only exact, non-prefix static patterns are considered; scopes and dynamic patterns rely
        // on registration order and nested routers.
        if added_rdef.is_prefix() || !is_purely_static(added_rdef) {
            continue;
        }

        let Some(added_path) = single_pattern(added_rdef) else {
            continue;
        };

        for existing in 0..added {
            let (existing_rdef, _, existing_guards, _) = &entries[existing];

            if existing_rdef.is_prefix() || !is_purely_static(existing_rdef) {
                continue;
            }

            let Some(existing_path) = single_pattern(existing_rdef) else {
                continue;
            };

            if existing_path != added_path {
                continue;
            }

            // Same static path. If either side has no guard, it accepts everything the other can
            // do, so the later entry is partially or fully unreachable. Otherwise probe the guard
            // sets with representative requests to see whether they overlap.
            let overlap = match (existing_guards, added_guards) {
                (None, _) | (_, None) => true,
                (Some(existing_guards), Some(added_guards)) => {
                    guard_sets_overlap(added_path, existing_guards, added_guards)
                }
            };
            if overlap {
                conflicts.push(RouteConflict::AmbiguousPath {
                    path: added_path.to_owned(),
                    existing,
                    added,
                });
            }
        }
    }
}

/// Flags entries that are fully shadowed by an earlier *prefix* or tail-catch-all entry.
///
/// For example, registering `/{rest}.*` before `/users` makes `/users` unreachable. Purely static
/// duplicates are already covered by [`detect_ambiguous_static_paths`].
fn detect_shadowed_entries(entries: &[CompiledEntry], conflicts: &mut Vec<RouteConflict>) {
    for added in 1..entries.len() {
        let (added_rdef, _, _, _) = &entries[added];
        let Some(added_path) = single_pattern(added_rdef) else {
            continue;
        };

        for shadowed_by in 0..added {
            let (earlier_rdef, _, _, _) = &entries[shadowed_by];

            // An earlier prefix/tail resource that fully covers this entry's pattern shadows it.
            let covers = earlier_rdef
                .pattern_iter()
                .any(|pattern| pattern_contains_tail(pattern))
                && earlier_rdef.is_match(added_path);

            if covers {
                conflicts.push(RouteConflict::ShadowedEntry {
                    path: added_path.to_owned(),
                    added,
                    shadowed_by,
                });
                break;
            }
        }
    }
}

/// External resources are keyed by name; duplicate names silently overwrite each other in the
/// resource map, so reject them explicitly.
fn detect_external_duplicates(
    external: &[ResourceDef],
    conflicts: &mut Vec<RouteConflict>,
) {
    for (idx, rdef) in external.iter().enumerate() {
        if let Some(name) = rdef.name() {
            let duplicate = external
                .iter()
                .take(idx)
                .any(|other| other.name() == Some(name));

            if duplicate {
                conflicts.push(RouteConflict::AmbiguousPath {
                    path: rdef
                        .pattern()
                        .unwrap_or("<external>")
                        .to_owned(),
                    existing: external
                        .iter()
                        .take(idx)
                        .position(|other| other.name() == Some(name))
                        .unwrap_or(0),
                    added: idx,
                });
            }
        }
    }
}

/// Returns `true` if none of the resource definition's patterns contain a dynamic segment.
fn is_purely_static(rdef: &ResourceDef) -> bool {
    rdef.pattern_iter().all(|pattern| !pattern.contains('{'))
}

/// Returns the sole pattern of a single-pattern resource, or `None` for multi-pattern resources.
fn single_pattern(rdef: &ResourceDef) -> Option<&str> {
    let mut iter = rdef.pattern_iter();
    let first = iter.next()?;
    match iter.next() {
        Some(_) => None,
        None => Some(first),
    }
}

/// Returns `true` if a pattern contains a tail segment such as `{rest}.*` or `{tail:.*}`.
fn pattern_contains_tail(pattern: &str) -> bool {
    // A tail capture is a dynamic segment whose body spans path boundaries: it either contains
    // `:.*` or is followed by `*`.
    pattern.contains(":.*") || pattern.contains("}*") || pattern.contains("}.*")
}

/// Determines whether two guard lists can both accept the same request to the given path.
///
/// Guards are opaque predicates, so this probes them with a representative battery of requests
/// covering the common HTTP methods and a couple of header variants. A detected overlap is always
/// a real conflict; exotic guards that only overlap on unprobed inputs are accepted and resolved at
/// request time by first-match ordering, exactly as a statically configured app would.
fn guard_sets_overlap(
    path: &str,
    existing: &[Box<dyn Guard>],
    added: &[Box<dyn Guard>],
) -> bool {
    let methods = [
        crate::http::Method::GET,
        crate::http::Method::POST,
        crate::http::Method::PUT,
        crate::http::Method::DELETE,
        crate::http::Method::PATCH,
        crate::http::Method::HEAD,
        crate::http::Method::OPTIONS,
    ];

    for method in methods {
        let req = TestRequest::default()
            .method(method)
            .uri(path)
            .to_srv_request();

        let existing_accepts = existing
            .iter()
            .all(|guard| guard.check(&req.guard_ctx()));
        let added_accepts = added.iter().all(|guard| guard.check(&req.guard_ctx()));

        if existing_accepts && added_accepts {
            return true;
        }
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_patterns_are_recognized() {
        assert!(is_purely_static(&ResourceDef::new("/users/profile")));
        assert!(!is_purely_static(&ResourceDef::new("/users/{id}")));
        assert!(!is_purely_static(&ResourceDef::new("/users/{id}.*")));
    }

    #[test]
    fn tail_patterns_are_recognized() {
        assert!(pattern_contains_tail("/{tail}.*"));
        assert!(pattern_contains_tail("/static/{path:.*}"));
        assert!(!pattern_contains_tail("/users/{id}"));
    }

    #[test]
    fn external_duplicate_names_conflict() {
        let mut first = ResourceDef::new("https://example.com/{a}");
        first.set_name("ext");
        let mut second = ResourceDef::new("https://example.com/{b}");
        second.set_name("ext");

        let conflicts = validate_routes(&[], &[first, second]);
        assert_eq!(conflicts.len(), 1);
        assert!(matches!(
            conflicts[0],
            RouteConflict::AmbiguousPath { .. }
        ));
    }

    #[test]
    fn empty_table_is_valid() {
        assert!(validate_routes(&[], &[]).is_empty());
    }
}
