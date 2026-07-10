use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::{Digest, Sha1};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TextComponent {
    Insert {
        i: String,
        p: usize,
        #[serde(skip_serializing_if = "Option::is_none")]
        u: Option<bool>,
    },
    Delete {
        d: String,
        p: usize,
        #[serde(skip_serializing_if = "Option::is_none")]
        u: Option<bool>,
    },
    Comment {
        c: String,
        p: usize,
        t: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        u: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        resolved: Option<bool>,
    },
}

impl TextComponent {
    pub fn position(&self) -> usize {
        match self {
            Self::Insert { p, .. } | Self::Delete { p, .. } | Self::Comment { p, .. } => *p,
        }
    }

    pub fn text(&self) -> &str {
        match self {
            Self::Insert { i, .. } => i,
            Self::Delete { d, .. } => d,
            Self::Comment { c, .. } => c,
        }
    }

    fn is_empty(&self) -> bool {
        self.text().is_empty()
    }
}

pub type TextOperation = Vec<TextComponent>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareJsUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
    pub op: TextOperation,
    pub v: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default, rename = "dupIfSource", skip_serializing_if = "Vec::is_empty")]
    pub dup_if_source: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dup: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<UpdateMeta>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<i64>,
    #[serde(default, rename = "user_id", skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tc: Option<bool>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedShareJsUpdate {
    pub updated_doc_lines: Vec<String>,
    pub version: i64,
    pub applied_ops: Vec<ShareJsUpdate>,
}

pub fn apply_current_version_update(
    lines: &[String],
    version: i64,
    mut update: ShareJsUpdate,
    max_doc_utf16_len: Option<usize>,
) -> Result<AppliedShareJsUpdate, OtError> {
    if update.v != version {
        return Err(OtError::VersionMismatch {
            expected: version,
            actual: update.v,
        });
    }
    sanitize_update(&mut update);
    apply_prepared_current_version_update(lines, version, update, max_doc_utf16_len, true)
}

pub fn apply_sharejs_update(
    lines: &[String],
    current_version: i64,
    mut update: ShareJsUpdate,
    previous_ops: &[ShareJsUpdate],
    maximum_age: i64,
    max_doc_utf16_len: Option<usize>,
    timestamp_millis: Option<i64>,
) -> Result<AppliedShareJsUpdate, OtError> {
    if update.v < 0 {
        return Err(OtError::VersionMissing);
    }
    if update.v > current_version {
        return Err(OtError::FutureVersion {
            current: current_version,
            actual: update.v,
        });
    }
    if update.v + maximum_age < current_version {
        return Err(OtError::OpTooOld {
            current: current_version,
            actual: update.v,
            maximum_age,
        });
    }
    let incoming_version = update.v;
    if previous_ops.len() as i64 != current_version - update.v {
        return Err(OtError::MissingPreviousOps {
            expected: (current_version - update.v) as usize,
            actual: previous_ops.len(),
        });
    }
    sanitize_update(&mut update);

    let meta = update.meta.get_or_insert_with(UpdateMeta::default);
    meta.ts = timestamp_millis.or(meta.ts);

    for old_op in previous_ops {
        if let Some(source) = old_op.meta.as_ref().and_then(|meta| meta.source.as_deref())
            && update
                .dup_if_source
                .iter()
                .any(|candidate| candidate == source)
        {
            update.dup = Some(true);
            return Err(OtError::OpAlreadySubmitted(Box::new(update)));
        }

        update.op = transform(&update.op, &old_op.op, Side::Left)?;
        update.v += 1;
    }

    apply_prepared_current_version_update(
        lines,
        current_version,
        update,
        max_doc_utf16_len,
        incoming_version == current_version,
    )
}

fn apply_prepared_current_version_update(
    lines: &[String],
    version: i64,
    mut update: ShareJsUpdate,
    max_doc_utf16_len: Option<usize>,
    validate_hash: bool,
) -> Result<AppliedShareJsUpdate, OtError> {
    if update.v != version {
        return Err(OtError::VersionMismatch {
            expected: version,
            actual: update.v,
        });
    }

    let snapshot = lines.join("\n");
    let updated_snapshot = apply(&snapshot, &update.op)?;
    if let Some(limit) = max_doc_utf16_len
        && utf16_len(&updated_snapshot) > limit
    {
        return Err(OtError::DocumentTooLarge {
            limit,
            actual: utf16_len(&updated_snapshot),
        });
    }

    if validate_hash && let Some(hash) = update.hash.as_deref() {
        let actual = sharejs_hash(&updated_snapshot);
        if actual != hash {
            return Err(OtError::InvalidHash {
                expected: hash.to_string(),
                actual,
            });
        }
    }

    let new_version = version + 1;
    update.v = version;
    Ok(AppliedShareJsUpdate {
        updated_doc_lines: split_sharejs_lines(&updated_snapshot),
        version: new_version,
        applied_ops: vec![update],
    })
}

pub fn sanitize_update(update: &mut ShareJsUpdate) {
    for component in &mut update.op {
        if let TextComponent::Insert { i, .. } = component {
            *i = sanitize_insert_text(i);
        }
    }
}

fn sanitize_insert_text(value: &str) -> String {
    let mut sanitized = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch as u32 > 0xFFFF {
            sanitized.push('\u{FFFD}');
            sanitized.push('\u{FFFD}');
        } else {
            sanitized.push(ch);
        }
    }
    sanitized
}

pub fn apply(snapshot: &str, op: &[TextComponent]) -> Result<String, OtError> {
    validate_operation(op)?;
    let mut snapshot = snapshot.to_string();
    for component in op {
        match component {
            TextComponent::Insert { i, p, .. } => {
                let byte_index = byte_index_for_utf16_position(&snapshot, *p)?;
                snapshot.insert_str(byte_index, i);
            }
            TextComponent::Delete { d, p, .. } => {
                let start = byte_index_for_utf16_position(&snapshot, *p)?;
                let end = byte_index_for_utf16_position(&snapshot, p + utf16_len(d))?;
                let deleted = &snapshot[start..end];
                if deleted != d {
                    return Err(OtError::DeleteMismatch {
                        expected: d.clone(),
                        actual: deleted.to_string(),
                    });
                }
                snapshot.replace_range(start..end, "");
            }
            TextComponent::Comment { c, p, .. } => {
                let start = byte_index_for_utf16_position(&snapshot, *p)?;
                let end = byte_index_for_utf16_position(&snapshot, p + utf16_len(c))?;
                let commented = &snapshot[start..end];
                if commented != c {
                    return Err(OtError::CommentMismatch {
                        expected: c.clone(),
                        actual: commented.to_string(),
                    });
                }
            }
        }
    }
    Ok(snapshot)
}

pub fn compose(op1: &[TextComponent], op2: &[TextComponent]) -> Result<TextOperation, OtError> {
    validate_operation(op1)?;
    validate_operation(op2)?;
    let mut new_op = op1.to_vec();
    for component in op2 {
        append(&mut new_op, component.clone());
    }
    Ok(new_op)
}

pub fn transform(
    op: &[TextComponent],
    other: &[TextComponent],
    side: Side,
) -> Result<TextOperation, OtError> {
    validate_operation(op)?;
    validate_operation(other)?;
    let mut transformed = op.to_vec();
    for other_component in other {
        let mut next = Vec::new();
        for component in transformed {
            transform_component(&mut next, component, other_component, side)?;
        }
        transformed = next;
    }
    Ok(transformed)
}

pub fn transform_component(
    dest: &mut TextOperation,
    component: TextComponent,
    other: &TextComponent,
    side: Side,
) -> Result<(), OtError> {
    validate_component(&component)?;
    validate_component(other)?;

    match component {
        TextComponent::Insert { i, p, u } => {
            append(
                dest,
                TextComponent::Insert {
                    i,
                    p: transform_position(p, other, side == Side::Right)?,
                    u,
                },
            );
        }
        TextComponent::Delete { d, p, u } => transform_delete(dest, d, p, u, other)?,
        TextComponent::Comment {
            c,
            p,
            t,
            u,
            resolved,
        } => transform_comment(dest, c, p, t, u, resolved, other)?,
    }

    Ok(())
}

pub fn invert(op: &[TextComponent]) -> TextOperation {
    op.iter()
        .rev()
        .filter_map(|component| match component {
            TextComponent::Insert { i, p, .. } => Some(TextComponent::Delete {
                d: i.clone(),
                p: *p,
                u: None,
            }),
            TextComponent::Delete { d, p, .. } => Some(TextComponent::Insert {
                i: d.clone(),
                p: *p,
                u: None,
            }),
            TextComponent::Comment { .. } => None,
        })
        .collect()
}

pub fn sharejs_hash(content: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(format!("blob {}\0", utf16_len(content)).as_bytes());
    hasher.update(content.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn split_sharejs_lines(snapshot: &str) -> Vec<String> {
    let bytes = snapshot.as_bytes();
    let mut lines = Vec::new();
    let mut start = 0;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\r' => {
                lines.push(snapshot[start..index].to_string());
                index += 1;
                if index < bytes.len() && bytes[index] == b'\n' {
                    index += 1;
                }
                start = index;
            }
            b'\n' => {
                lines.push(snapshot[start..index].to_string());
                index += 1;
                start = index;
            }
            _ => index += 1,
        }
    }
    lines.push(snapshot[start..].to_string());
    lines
}

fn transform_delete(
    dest: &mut TextOperation,
    d: String,
    p: usize,
    u: Option<bool>,
    other: &TextComponent,
) -> Result<(), OtError> {
    match other {
        TextComponent::Insert { i, p: other_p, .. } => {
            let mut text = d.as_str();
            if p < *other_p {
                let split = (other_p - p).min(utf16_len(&d));
                append(
                    dest,
                    TextComponent::Delete {
                        d: slice_utf16(text, 0, split)?.to_string(),
                        p,
                        u,
                    },
                );
                text = slice_utf16(text, split, utf16_len(text))?;
            }
            if !text.is_empty() {
                append(
                    dest,
                    TextComponent::Delete {
                        d: text.to_string(),
                        p: p + utf16_len(i),
                        u,
                    },
                );
            }
        }
        TextComponent::Delete {
            d: other_d,
            p: other_p,
            ..
        } => {
            let other_len = utf16_len(other_d);
            let delete_len = utf16_len(&d);
            if p >= other_p + other_len {
                append(
                    dest,
                    TextComponent::Delete {
                        d,
                        p: p - other_len,
                        u,
                    },
                );
            } else if p + delete_len <= *other_p {
                append(dest, TextComponent::Delete { d, p, u });
            } else {
                let mut new_text = String::new();
                if p < *other_p {
                    new_text.push_str(slice_utf16(&d, 0, other_p - p)?);
                }
                if p + delete_len > other_p + other_len {
                    new_text.push_str(slice_utf16(&d, other_p + other_len - p, delete_len)?);
                }
                validate_delete_overlap(&d, p, other_d, *other_p)?;
                if !new_text.is_empty() {
                    append(
                        dest,
                        TextComponent::Delete {
                            d: new_text,
                            p: transform_position(p, other, false)?,
                            u,
                        },
                    );
                }
            }
        }
        TextComponent::Comment { .. } => append(dest, TextComponent::Delete { d, p, u }),
    }
    Ok(())
}

fn transform_comment(
    dest: &mut TextOperation,
    c: String,
    p: usize,
    t: Option<String>,
    u: Option<bool>,
    resolved: Option<bool>,
    other: &TextComponent,
) -> Result<(), OtError> {
    match other {
        TextComponent::Insert { i, p: other_p, .. } => {
            let comment_len = utf16_len(&c);
            if p < *other_p && *other_p < p + comment_len {
                let offset = other_p - p;
                let new_text = format!(
                    "{}{}{}",
                    slice_utf16(&c, 0, offset)?,
                    i,
                    slice_utf16(&c, offset, comment_len)?
                );
                append(
                    dest,
                    TextComponent::Comment {
                        c: new_text,
                        p,
                        t,
                        u,
                        resolved,
                    },
                );
            } else {
                append(
                    dest,
                    TextComponent::Comment {
                        c,
                        p: transform_position(p, other, true)?,
                        t,
                        u,
                        resolved,
                    },
                );
            }
        }
        TextComponent::Delete {
            d: other_d,
            p: other_p,
            ..
        } => {
            let other_len = utf16_len(other_d);
            let comment_len = utf16_len(&c);
            if p >= other_p + other_len {
                append(
                    dest,
                    TextComponent::Comment {
                        c,
                        p: p - other_len,
                        t,
                        u,
                        resolved,
                    },
                );
            } else if p + comment_len <= *other_p {
                append(
                    dest,
                    TextComponent::Comment {
                        c,
                        p,
                        t,
                        u,
                        resolved,
                    },
                );
            } else {
                let mut new_text = String::new();
                if p < *other_p {
                    new_text.push_str(slice_utf16(&c, 0, other_p - p)?);
                }
                if p + comment_len > other_p + other_len {
                    new_text.push_str(slice_utf16(&c, other_p + other_len - p, comment_len)?);
                }
                validate_delete_overlap(&c, p, other_d, *other_p)?;
                append(
                    dest,
                    TextComponent::Comment {
                        c: new_text,
                        p: transform_position(p, other, false)?,
                        t,
                        u,
                        resolved,
                    },
                );
            }
        }
        TextComponent::Comment { .. } => append(
            dest,
            TextComponent::Comment {
                c,
                p,
                t,
                u,
                resolved,
            },
        ),
    }
    Ok(())
}

fn transform_position(
    position: usize,
    component: &TextComponent,
    insert_after: bool,
) -> Result<usize, OtError> {
    match component {
        TextComponent::Insert { i, p, .. } => {
            if *p < position || (*p == position && insert_after) {
                Ok(position + utf16_len(i))
            } else {
                Ok(position)
            }
        }
        TextComponent::Delete { d, p, .. } => {
            if position <= *p {
                Ok(position)
            } else if position <= p + utf16_len(d) {
                Ok(*p)
            } else {
                Ok(position - utf16_len(d))
            }
        }
        TextComponent::Comment { .. } => Ok(position),
    }
}

fn append(op: &mut TextOperation, component: TextComponent) {
    if component.is_empty() {
        return;
    }
    let Some(last) = op.last_mut() else {
        op.push(component);
        return;
    };

    match (last, &component) {
        (
            TextComponent::Insert {
                i: last_i,
                p: last_p,
                ..
            },
            TextComponent::Insert { i, p, .. },
        ) if *last_p <= *p && *p <= *last_p + utf16_len(last_i) => {
            let byte_index = byte_index_for_utf16_position(last_i, *p - *last_p)
                .expect("component positions were already validated");
            last_i.insert_str(byte_index, i);
        }
        (
            TextComponent::Delete {
                d: last_d,
                p: last_p,
                ..
            },
            TextComponent::Delete { d, p, .. },
        ) if *p <= *last_p && *last_p <= *p + utf16_len(d) => {
            let mut merged = d.clone();
            let byte_index = byte_index_for_utf16_position(&merged, *last_p - *p)
                .expect("component positions were already validated");
            merged.insert_str(byte_index, last_d);
            *last_d = merged;
            *last_p = *p;
        }
        _ => op.push(component),
    }
}

fn validate_operation(op: &[TextComponent]) -> Result<(), OtError> {
    for component in op {
        validate_component(component)?;
    }
    Ok(())
}

fn validate_component(component: &TextComponent) -> Result<(), OtError> {
    if component.is_empty() {
        return Err(OtError::EmptyComponent);
    }
    Ok(())
}

fn validate_delete_overlap(
    text: &str,
    position: usize,
    other_text: &str,
    other_position: usize,
) -> Result<(), OtError> {
    let intersect_start = position.max(other_position);
    let intersect_end = (position + utf16_len(text)).min(other_position + utf16_len(other_text));
    let intersection = slice_utf16(text, intersect_start - position, intersect_end - position)?;
    let other_intersection = slice_utf16(
        other_text,
        intersect_start - other_position,
        intersect_end - other_position,
    )?;
    if intersection != other_intersection {
        return Err(OtError::DeleteOverlapMismatch);
    }
    Ok(())
}

fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

fn byte_index_for_utf16_position(text: &str, position: usize) -> Result<usize, OtError> {
    if position == 0 {
        return Ok(0);
    }

    let mut units_seen = 0;
    for (byte_index, ch) in text.char_indices() {
        if units_seen == position {
            return Ok(byte_index);
        }
        units_seen += ch.len_utf16();
        if units_seen > position {
            return Err(OtError::InvalidPosition(position));
        }
    }
    if units_seen == position {
        Ok(text.len())
    } else {
        Err(OtError::InvalidPosition(position))
    }
}

fn slice_utf16(text: &str, start: usize, end: usize) -> Result<&str, OtError> {
    let start = byte_index_for_utf16_position(text, start)?;
    let end = byte_index_for_utf16_position(text, end)?;
    Ok(&text[start..end])
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OtError {
    #[error("component text cannot be empty")]
    EmptyComponent,
    #[error("position is not a valid UTF-8 boundary: {0}")]
    InvalidPosition(usize),
    #[error("delete component '{expected}' does not match deleted text '{actual}'")]
    DeleteMismatch { expected: String, actual: String },
    #[error("comment component '{expected}' does not match commented text '{actual}'")]
    CommentMismatch { expected: String, actual: String },
    #[error("delete ops delete different text in the same region of the document")]
    DeleteOverlapMismatch,
    #[error("update version mismatch: expected {expected}, got {actual}")]
    VersionMismatch { expected: i64, actual: i64 },
    #[error("invalid hash: expected {expected}, got {actual}")]
    InvalidHash { expected: String, actual: String },
    #[error("document is too large: limit {limit}, actual {actual}")]
    DocumentTooLarge { limit: usize, actual: usize },
    #[error("version missing")]
    VersionMissing,
    #[error("op at future version: current {current}, got {actual}")]
    FutureVersion { current: i64, actual: i64 },
    #[error("op too old: current {current}, got {actual}, maximum age {maximum_age}")]
    OpTooOld {
        current: i64,
        actual: i64,
        maximum_age: i64,
    },
    #[error("missing previous ops: expected {expected}, got {actual}")]
    MissingPreviousOps { expected: usize, actual: usize },
    #[error("op already submitted")]
    OpAlreadySubmitted(Box<ShareJsUpdate>),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ins(i: &str, p: usize) -> TextComponent {
        TextComponent::Insert {
            i: i.to_string(),
            p,
            u: None,
        }
    }

    fn del(d: &str, p: usize) -> TextComponent {
        TextComponent::Delete {
            d: d.to_string(),
            p,
            u: None,
        }
    }

    fn comment(c: &str, p: usize) -> TextComponent {
        TextComponent::Comment {
            c: c.to_string(),
            p,
            t: None,
            u: None,
            resolved: None,
        }
    }

    fn update(op: TextOperation, version: i64, hash: Option<&str>) -> ShareJsUpdate {
        ShareJsUpdate {
            doc: Some("doc-id".to_string()),
            op,
            v: version,
            hash: hash.map(ToString::to_string),
            dup_if_source: Vec::new(),
            dup: None,
            meta: None,
        }
    }

    fn sourced_update(op: TextOperation, version: i64, source: &str) -> ShareJsUpdate {
        ShareJsUpdate {
            meta: Some(UpdateMeta {
                source: Some(source.to_string()),
                ..UpdateMeta::default()
            }),
            ..update(op, version, None)
        }
    }

    #[test]
    fn applies_insert_delete_and_comment_like_sharejs_text() {
        assert_eq!(apply("foo", &[ins("bar", 2)]).unwrap(), "fobaro");
        assert_eq!(apply("foo123bar", &[del("123", 3)]).unwrap(), "foobar");
        assert_eq!(
            apply("foo123bar", &[comment("123", 3)]).unwrap(),
            "foo123bar"
        );
        assert!(matches!(
            apply("foo123bar", &[del("456", 3)]),
            Err(OtError::DeleteMismatch { .. })
        ));
        assert!(matches!(
            apply("foo123bar", &[comment("456", 3)]),
            Err(OtError::CommentMismatch { .. })
        ));
    }

    #[test]
    fn transforms_insert_insert_like_sharejs_text() {
        let mut dest = Vec::new();
        transform_component(&mut dest, ins("foo", 9), &ins("bar", 3), Side::Left).unwrap();
        assert_eq!(dest, vec![ins("foo", 12)]);

        let mut dest = Vec::new();
        transform_component(&mut dest, ins("foo", 3), &ins("bar", 3), Side::Right).unwrap();
        assert_eq!(dest, vec![ins("foo", 6)]);

        let mut dest = Vec::new();
        transform_component(&mut dest, ins("foo", 3), &ins("bar", 3), Side::Left).unwrap();
        assert_eq!(dest, vec![ins("foo", 3)]);
    }

    #[test]
    fn transforms_delete_delete_overlap_like_sharejs_text() {
        let mut dest = Vec::new();
        transform_component(&mut dest, del("abc", 3), &del("bcd", 4), Side::Left).unwrap();
        assert_eq!(dest, vec![del("a", 3)]);

        let mut dest = Vec::new();
        transform_component(&mut dest, del("bcd", 4), &del("abc", 3), Side::Right).unwrap();
        assert_eq!(dest, vec![del("d", 3)]);
    }

    #[test]
    fn compose_merges_adjacent_insertions_and_deletions() {
        assert_eq!(
            compose(&[ins("a", 0)], &[ins("bc", 1)]).unwrap(),
            vec![ins("abc", 0)]
        );
        assert_eq!(
            compose(&[del("bc", 1)], &[del("a", 0)]).unwrap(),
            vec![del("abc", 0)]
        );
    }

    #[test]
    fn transformed_ops_converge_for_representative_pairs() {
        let snapshot = "123";
        let ops = [
            ins("a", 0),
            ins("bc", 2),
            del("1", 0),
            del("23", 1),
            comment("1", 0),
            comment("23", 1),
        ];

        for op1 in &ops {
            for op2 in &ops {
                let op1_t = transform(
                    std::slice::from_ref(op1),
                    std::slice::from_ref(op2),
                    Side::Left,
                )
                .unwrap();
                let op2_t = transform(
                    std::slice::from_ref(op2),
                    std::slice::from_ref(op1),
                    Side::Right,
                )
                .unwrap();
                let snapshot12 =
                    apply(&apply(snapshot, std::slice::from_ref(op1)).unwrap(), &op2_t).unwrap();
                let snapshot21 =
                    apply(&apply(snapshot, std::slice::from_ref(op2)).unwrap(), &op1_t).unwrap();
                assert_eq!(snapshot12, snapshot21, "op1={op1:?} op2={op2:?}");
            }
        }
    }

    #[test]
    fn sharejs_hash_matches_known_sha1_format() {
        assert_eq!(
            sharejs_hash("onefoo\ntwo"),
            "a4f7f171191a149e8544235864c9b0e7fc6b6391"
        );
    }

    #[test]
    fn applies_current_version_sharejs_update() {
        let lines = vec!["one".to_string(), "two".to_string()];
        let content = "onefoo\ntwo";
        let result = apply_current_version_update(
            &lines,
            34,
            update(vec![ins("foo", 3)], 34, Some(&sharejs_hash(content))),
            None,
        )
        .unwrap();

        assert_eq!(result.updated_doc_lines, vec!["onefoo", "two"]);
        assert_eq!(result.version, 35);
        assert_eq!(result.applied_ops.len(), 1);
    }

    #[test]
    fn transforms_stale_update_through_previous_ops() {
        let lines = vec!["aXbc".to_string()];
        let previous = sourced_update(vec![ins("X", 1)], 1, "old-source");
        let result = apply_sharejs_update(
            &lines,
            2,
            update(vec![ins("Y", 3)], 1, None),
            &[previous],
            80,
            None,
            Some(123),
        )
        .unwrap();

        assert_eq!(result.updated_doc_lines, vec!["aXbcY"]);
        assert_eq!(result.version, 3);
        assert_eq!(result.applied_ops[0].v, 2);
        assert_eq!(result.applied_ops[0].op, vec![ins("Y", 4)]);
        assert_eq!(result.applied_ops[0].meta.as_ref().unwrap().ts, Some(123));
    }

    #[test]
    fn detects_duplicate_source_during_stale_transform() {
        let lines = vec!["aXbc".to_string()];
        let previous = sourced_update(vec![ins("X", 1)], 1, "client-op-1");
        let mut incoming = update(vec![ins("Y", 3)], 1, None);
        incoming.dup_if_source = vec!["client-op-1".to_string()];
        let error =
            apply_sharejs_update(&lines, 2, incoming, &[previous], 80, None, None).unwrap_err();

        match error {
            OtError::OpAlreadySubmitted(update) => assert_eq!(update.dup, Some(true)),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn rejects_future_too_old_and_missing_previous_ops() {
        let lines = vec!["abc".to_string()];
        assert!(matches!(
            apply_sharejs_update(
                &lines,
                2,
                update(vec![ins("x", 0)], 3, None),
                &[],
                80,
                None,
                None
            ),
            Err(OtError::FutureVersion {
                current: 2,
                actual: 3
            })
        ));
        assert!(matches!(
            apply_sharejs_update(
                &lines,
                100,
                update(vec![ins("x", 0)], 1, None),
                &[],
                80,
                None,
                None
            ),
            Err(OtError::OpTooOld {
                current: 100,
                actual: 1,
                maximum_age: 80
            })
        ));
        assert!(matches!(
            apply_sharejs_update(
                &lines,
                3,
                update(vec![ins("x", 0)], 1, None),
                &[],
                80,
                None,
                None
            ),
            Err(OtError::MissingPreviousOps {
                expected: 2,
                actual: 0
            })
        ));
    }

    #[test]
    fn rejects_non_current_version_update_until_transform_is_applied() {
        let lines = vec!["one".to_string()];
        assert!(matches!(
            apply_current_version_update(&lines, 34, update(vec![ins("x", 0)], 33, None), None),
            Err(OtError::VersionMismatch {
                expected: 34,
                actual: 33
            })
        ));
    }

    #[test]
    fn sanitizes_non_bmp_insertions_like_node_surrogate_replacement() {
        let lines = vec!["one".to_string()];
        let result =
            apply_current_version_update(&lines, 1, update(vec![ins("𝐀", 3)], 1, None), None)
                .unwrap();
        assert_eq!(result.updated_doc_lines, vec!["one\u{FFFD}\u{FFFD}"]);
        assert_eq!(result.applied_ops[0].op, vec![ins("\u{FFFD}\u{FFFD}", 3)]);
    }

    #[test]
    fn splits_sharejs_lines_like_javascript_regex() {
        assert_eq!(
            split_sharejs_lines("a\r\nb\nc\rd\n"),
            vec!["a", "b", "c", "d", ""]
        );
    }

    #[test]
    fn preserves_unknown_update_meta_fields() {
        let json = serde_json::json!({
            "doc": "doc-id",
            "op": [{"i": "x", "p": 0}],
            "v": 1,
            "meta": {
                "source": "client-1",
                "custom_flag": true,
                "nested": {"value": 42}
            }
        });
        let update: ShareJsUpdate = serde_json::from_value(json).unwrap();
        assert_eq!(
            update.meta.as_ref().unwrap().extra["custom_flag"],
            serde_json::json!(true)
        );
        assert_eq!(
            update.meta.as_ref().unwrap().extra["nested"],
            serde_json::json!({"value": 42})
        );

        let serialized = serde_json::to_value(update).unwrap();
        assert_eq!(serialized["meta"]["custom_flag"], serde_json::json!(true));
        assert_eq!(
            serialized["meta"]["nested"],
            serde_json::json!({"value": 42})
        );
    }
}
