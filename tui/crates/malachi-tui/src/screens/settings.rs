use malachi_client::api::{Cluster, MeCapability};
use malachi_client::catalog::{Catalog, Locale};
use malachi_client::text::SafeText;
use malachi_tui_core::Command;

use super::{Ctx, joined};
use crate::page::{Ask, Body, Cell, Entry, Field, Page, Panel, Row, Table};
use crate::prefs::Choice;
use crate::store::Question;
use crate::version::version;

pub(super) fn page(ctx: &Ctx<'_>, view: usize) -> Page {
    let note = ctx
        .kept_in
        .map_or_else(|| ctx.t("tui.settings.not_kept"), |path| ctx.fill("tui.settings.kept_in", &[("path", &path)]));
    let mut page = Page { note: Some(note), ..Page::default() };
    if ctx.wide {
        page.rows = vec![vec![appearance(ctx), about(ctx)], vec![keyboard(ctx)]];
    } else {
        page.views = ["settings.appearance", "settings.about", "settings.keymap"].map(|view| ctx.t(view)).into();
        page.rows = vec![vec![match view {
            0 => appearance(ctx),
            1 => about(ctx),
            _ => keyboard(ctx),
        }]];
    }
    if ctx.me.capabilities.contains(&MeCapability::ReadCluster) {
        page.asks.push(Ask::every(30, Question::Cluster));
    }
    page
}

fn appearance(ctx: &Ctx<'_>) -> Panel {
    let field = |choice: Choice| Field {
        label: ctx.t(label(choice)),
        entry: Entry::Choice {
            options: choice.options().into_iter().map(|option| named(ctx.catalog, choice, option)).collect(),
            at: ctx.prefs.at(choice),
        },
        first: true,
    };
    let body = Body::Form(Choice::ALL.map(field).into());
    Panel { title: ctx.t("settings.appearance"), body, ..Panel::default() }
}

const fn label(choice: Choice) -> &'static str {
    match choice {
        Choice::Theme => "settings.theme",
        Choice::Background => "tui.settings.background",
        Choice::Color => "tui.settings.color",
        Choice::Glyphs => "tui.settings.glyphs",
        Choice::Mouse => "tui.settings.mouse",
        Choice::Locale => "settings.language",
    }
}

/// What was chosen, as the panel names it.
pub(crate) fn chosen(catalog: &Catalog, choice: Choice, option: &str) -> SafeText {
    SafeText::new(&format!("{}: {}", catalog.text(label(choice)), named(catalog, choice, option)))
}

fn named(catalog: &Catalog, choice: Choice, option: &str) -> SafeText {
    if let Some(locale) = Locale::named(option) {
        return SafeText::new(match locale {
            Locale::EnUs => "English",
            Locale::PtBr => "Português",
        });
    }
    let key = match choice {
        Choice::Theme => format!("settings.theme.{option}"),
        Choice::Locale => "settings.language.auto".to_owned(),
        Choice::Mouse => format!("settings.shortcuts.{option}"),
        Choice::Background => format!("tui.settings.background_{option}"),
        // the names are those of the command line
        Choice::Color | Choice::Glyphs => return SafeText::new(option),
    };
    SafeText::new(catalog.text(&key))
}

fn about(ctx: &Ctx<'_>) -> Panel {
    let me = ctx.me;
    let user = me.username.as_ref().map_or_else(|| ctx.t("shell.anonymous"), malachi_client::text::Text::shown);
    let role = me.role.as_ref().map_or_else(|| ctx.t("shell.no_role"), |role| SafeText::new(role.word()));
    let permissions = joined(&me.permissions, " ");
    let release = |cluster: &Cluster| {
        let of_node =
            |node: &malachi_client::api::ClusterNode| Some(format!("{} ({})", node.version.as_ref()?, node.name));
        cluster.nodes.iter().filter_map(of_node).collect::<Vec<_>>().join(", ")
    };
    let releases = ctx.store.look::<Cluster>(&Question::Cluster).data.map(release).filter(|text| !text.is_empty());
    let body = Body::Facts(vec![
        (ctx.t("settings.about.user"), Cell::text(user)),
        (ctx.t("settings.about.role"), Cell::text(role)),
        (
            ctx.t("settings.about.permissions"),
            if permissions.is_empty() { Cell::plain("-") } else { Cell::text(permissions) },
        ),
        (ctx.t("settings.timezone"), Cell::plain(ctx.zone.name())),
        (ctx.t("settings.about.release"), ctx.known(releases, |releases| Cell::plain(&releases))),
        (SafeText::new("malachi-tui"), Cell::plain(version())),
        (ctx.t("settings.about.source"), Cell::plain("github.com/malachi-hq/malachi")),
    ]);
    Panel { title: ctx.t("settings.about"), body, ..Panel::default() }
}

fn keyboard(ctx: &Ctx<'_>) -> Panel {
    let row = |command: Command| {
        let keys: Vec<_> = ctx.keymap.keys(command).map(|key| key.to_string()).collect();
        Row {
            id: command.label().to_owned(),
            cells: vec![Cell::plain(&keys.join(", ")), Cell::text(ctx.t(command.label()))],
            opens: None,
        }
    };
    let bound = Command::all().filter(|command| ctx.keymap.keys(*command).next().is_some());
    let columns = ctx.columns([("settings.keymap.key", false, 0), ("settings.keymap.action", false, 0)]);
    let body = Body::Table(Table { columns, rows: bound.map(row).collect() });
    Panel { title: ctx.t("settings.keymap"), body, ..Panel::default() }
}
