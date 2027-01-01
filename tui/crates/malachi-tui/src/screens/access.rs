use malachi_client::api::{Lockout, Session, User};
use malachi_client::listing::Listing;
use malachi_client::text::SafeText;

use super::{Ctx, int, joined, length, milliseconds, more, shown};
use crate::page::{Ask, Body, Cell, Page, Panel, Row, Table};
use crate::store::Question;

pub(super) fn page(ctx: &Ctx<'_>, view: usize) -> Page {
    let (panel, question) = match view {
        0 => (users(ctx), Question::Users),
        1 => (grants(ctx), Question::Users),
        2 => (sessions(ctx), Question::Sessions),
        _ => (lockouts(ctx), Question::Lockouts),
    };
    let views = ["access.users", "access.grants", "access.sessions", "access.lockouts"].map(|view| ctx.t(view)).into();
    Page { views, ..Page::of(vec![panel]) }.asking(vec![Ask::every(15, question)])
}

fn users(ctx: &Ctx<'_>) -> Panel {
    let columns = ctx.columns([
        ("access.user", false, 0),
        ("access.role", false, 0),
        ("access.permissions", false, 0),
        ("access.grants", true, 0),
        ("access.created", false, 1),
    ]);
    ctx.list(
        ctx.t("access.users"),
        &Question::Users,
        columns,
        ctx.nothing("access.no_users", None),
        |users: &[User]| {
            let row = |user: &User| {
                let permissions = joined(&user.permissions, " ");
                Row {
                    id: user.username.raw().to_owned(),
                    cells: vec![
                        shown(&user.username),
                        Cell::plain(user.effective_role.as_ref().map_or("-", |role| role.word())),
                        if permissions.is_empty() { Cell::plain("-") } else { Cell::text(permissions) },
                        int(length(user.acls.len())),
                        ctx.known(user.created_at.as_ref(), |at| ctx.time(at)),
                    ],
                    opens: None,
                }
            };
            users.iter().map(row).collect()
        },
    )
}

fn grants(ctx: &Ctx<'_>) -> Panel {
    let look = ctx.store.look::<Listing<User>>(&Question::Users);
    ctx.panel(ctx.t("access.grants"), &look, |users, panel| {
        let row = |(user, grant): (&User, &malachi_client::api::AclGrant)| Row {
            id: format!("{}\n{}\n{}", user.username.raw(), grant.operation.raw(), grant.resource.raw()),
            cells: vec![shown(&user.username), shown(&grant.operation), shown(&grant.resource)],
            opens: None,
        };
        let all = users.rows.iter().flat_map(|user| user.acls.iter().map(move |grant| (user, grant)));
        let rows: Vec<_> = all.map(row).collect();
        panel.corner = SafeText::new(&format!("{}{}", int(length(rows.len())).text, more(users)));
        panel.grows = users.can_grow().then_some(Question::Users);
        panel.body = if rows.is_empty() {
            ctx.nothing("access.no_grants", None)
        } else {
            let columns =
                ctx.columns([("access.user", false, 0), ("access.operation", false, 0), ("access.resource", false, 0)]);
            Body::Table(Table { columns, rows })
        };
        panel.notes.push(ctx.t("access.grants_note"));
    })
}

fn sessions(ctx: &Ctx<'_>) -> Panel {
    let columns = ctx.columns([
        ("access.user", false, 0),
        ("access.address", false, 0),
        ("node.label", false, 2),
        ("access.via", false, 1),
        ("access.started", false, 4),
        ("access.last_request", false, 0),
        ("access.expires", false, 3),
    ]);
    let empty = ctx.nothing("access.no_sessions", None);
    ctx.list(ctx.t("access.sessions"), &Question::Sessions, columns, empty, |sessions: &[Session]| {
        let row = |session: &Session| Row {
            id: session.session.raw().to_owned(),
            cells: vec![
                ctx.known(session.username.as_ref(), shown),
                shown(&session.ip),
                shown(&session.node),
                Cell::text(ctx.t(&format!("access.via.{}", session.via.word()))),
                ctx.time(&session.created_at),
                ctx.time(&session.last_activity),
                ctx.time(&session.expires_at),
            ],
            opens: None,
        };
        sessions.iter().map(row).collect()
    })
}

fn lockouts(ctx: &Ctx<'_>) -> Panel {
    let columns = ctx.columns([
        ("access.user", false, 0),
        ("access.address", false, 0),
        ("access.attempts", true, 0),
        ("access.locked_since", false, 1),
        ("access.remaining", true, 0),
    ]);
    let empty = ctx.nothing("access.no_lockouts", Some("access.no_lockouts_hint"));
    ctx.list(ctx.t("access.lockouts"), &Question::Lockouts, columns, empty, |lockouts: &[Lockout]| {
        let row = |lockout: &Lockout| Row {
            id: format!("{}\n{}", lockout.username.raw(), lockout.ip.raw()),
            cells: vec![
                shown(&lockout.username),
                shown(&lockout.ip),
                int(lockout.attempts),
                ctx.known(lockout.locked_at.as_ref(), |at| ctx.time(at)),
                milliseconds(lockout.remaining_ms),
            ],
            opens: None,
        };
        lockouts.iter().map(row).collect()
    })
}
