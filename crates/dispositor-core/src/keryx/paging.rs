use super::{Pagination, Variables, fold};
use std::collections::BTreeSet;

const OFFSET_LIMIT: &[(&str, &str)] = &[
    ("page_field_name", "page"),
    ("page_size_field_name", "size"),
    ("total_pages_field_name", "total_pages"),
    ("total_count_field_name", "total"),
    ("offset_field_name", "offset"),
    ("page_query_param", "page"),
    ("page_size_query_param", "size"),
    ("offset_query_param", "offset"),
    ("limit_query_param", "limit"),
    ("zero_based_pages", "false"),
    ("use_path_parameters", "false"),
    ("page_path_placeholder", "page"),
    ("page_size_path_placeholder", "size"),
    ("offset_path_placeholder", "offset"),
    ("limit_path_placeholder", "limit"),
];
const CURSOR: &[(&str, &str)] = &[
    ("paging_object_path", ""),
    ("next_cursor_field_name", "next"),
    ("has_more_field_name", "has_more"),
    ("page_size_field_name", "size"),
    ("cursor_query_param", "cursor"),
];

/// Strategy constructor defaults plus the declaration's option map. The pinned
/// C# orchestrator registers default instances and does not bind this map; this
/// is a declarative projection for a future executor, not a claim that it did.
pub(super) fn options(pagination: &Pagination) -> Variables {
    let defaults: &[(&str, &str)] = match fold(&pagination.strategy).as_str() {
        "offset-limit" => OFFSET_LIMIT,
        "cursor" => CURSOR,
        "link-header" => &[("link_header_name", "Link")],
        _ => &[],
    };
    let mut result: Variables = defaults
        .iter()
        .map(|&(k, v)| (k.into(), v.into()))
        .collect();
    result.extend(
        pagination
            .options
            .iter()
            .flatten()
            .map(|(k, v)| (fold(k), v.clone())),
    );
    result
}

pub(super) fn deferred(p: &Pagination, opts: &Variables) -> BTreeSet<String> {
    match fold(&p.strategy).as_str() {
        "offset-limit" if opts["use_path_parameters"].eq_ignore_ascii_case("true") => {
            ["page", "page_size", "offset", "limit"]
                .into_iter()
                .map(|key| fold(&opts[&format!("{key}_path_placeholder")]))
                .collect()
        }
        // An example-only strategy. Do not alias it to offset-limit. Preserve
        // its page slot when previewing, including the example's custom name.
        "page-based"
            if p.page_in_path == Some(true)
                || opts
                    .get("page_in_path")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")) =>
        {
            [
                fold(
                    p.page_param
                        .as_ref()
                        .or_else(|| opts.get("page_param"))
                        .map_or("page", String::as_str),
                ),
                "page_size".into(),
            ]
            .into()
        }
        _ => BTreeSet::new(),
    }
}

/// The source expansion picks the whole override. An example without a
/// strategy is explicitly a partial override in this port. A supplied strategy
/// still replaces the block, with constructor defaults for omitted fields.
pub(super) fn effective(
    inherited: Option<&Pagination>,
    patch: Option<&super::PaginationOverride>,
) -> Result<Option<Pagination>, super::SpecError> {
    let Some(patch) = patch else {
        return Ok(inherited.cloned());
    };
    let mut p = if let Some(strategy) = &patch.strategy {
        Pagination {
            strategy: strategy.clone(),
            page_size: 100,
            max_pages: 0,
            options: None,
            page_in_path: None,
            start_page: None,
            page_param: None,
            offset_param: None,
            limit_param: None,
        }
    } else {
        inherited.cloned().ok_or_else(|| {
            super::SpecError(
                "override pagination needs a strategy or an inherited pagination block".into(),
            )
        })?
    };
    if let Some(v) = patch.page_size {
        p.page_size = v;
    }
    if let Some(v) = patch.max_pages {
        p.max_pages = v;
    }
    if let Some(v) = &patch.options {
        p.options = Some(v.clone());
    }
    p.page_in_path = patch.page_in_path.or(p.page_in_path);
    p.start_page = patch.start_page.or(p.start_page);
    p.page_param = patch.page_param.clone().or(p.page_param);
    p.offset_param = patch.offset_param.clone().or(p.offset_param);
    p.limit_param = patch.limit_param.clone().or(p.limit_param);
    super::validate::pagination(&p, "override pagination")?;
    Ok(Some(p))
}
