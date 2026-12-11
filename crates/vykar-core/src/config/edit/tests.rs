use super::*;

mod corpus;
mod primitives;
mod props;
mod quoting;
mod repository;
mod sources;
mod views;

fn keep_daily(n: u64) -> RetentionForm {
    RetentionForm {
        keep_daily: Some(n),
        ..RetentionForm::default()
    }
}

fn new_repo(url: &str) -> NewRepository {
    NewRepository {
        url: url.to_string(),
        ..NewRepository::default()
    }
}

fn ok(text: &str, edit: ConfigEdit) -> String {
    match apply(text, &edit) {
        Ok(out) => out,
        Err(e) => panic!("{edit:?} on {text:?}: {e}"),
    }
}

fn update(index: usize, form: RepositoryForm) -> ConfigEdit {
    ConfigEdit::UpdateRepository { index, form }
}

/// Write `text` to a temp file and load it the way the CLI does.
fn load(text: &str) -> vykar_types::error::Result<Vec<crate::config::ResolvedRepo>> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vykar.yaml");
    std::fs::write(&path, text).unwrap();
    crate::config::load_and_resolve(&path)
}
