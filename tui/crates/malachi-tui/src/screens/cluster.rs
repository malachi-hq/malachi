use std::collections::BTreeSet;

use malachi_client::api::{
    AppendBudget, Cluster, ClusterNode, ClusterNodeStatus, ControlPlane, Flag, Flags, FormatMarker, FormatMarkerState,
    MachineVersion, ProducerStream, StateCounts, Vnode,
};
use malachi_client::format;
use malachi_client::listing::Listing;
use malachi_client::text::{SafeText, Text};
use malachi_client::wire::Int;
use malachi_tui_core::State;

use super::{Ctx, bytes, int, joined, length, milliseconds, of, shown};
use crate::page::{Ask, Body, Cell, Go, Page, Panel, Place, Row, Table};
use crate::store::Question;

pub(super) fn page(ctx: &Ctx<'_>, view: usize) -> Page {
    let page = match view {
        0 => nodes(ctx),
        1 => Page::of(vec![machines(ctx)]).asking(vec![Ask::every(10, Question::Cluster)]),
        2 => compatibility(ctx),
        3 => ring(ctx),
        _ => producers(ctx),
    };
    let views = ["cluster.nodes", "cluster.machines", "cluster.compatibility", "cluster.ring", "cluster.producers"];
    Page { views: views.map(|view| ctx.t(view)).into(), ..page }
}

fn nodes(ctx: &Ctx<'_>) -> Page {
    let look = ctx.store.look::<Cluster>(&Question::Cluster);
    let mut alive = ctx.figure("overview.nodes_alive", "…");
    let mut releases = ctx.figure("cluster.releases", "…");
    let mut plane = ctx.figure("cluster.control_plane", "…");
    if let Some(cluster) = look.data {
        let up = cluster.nodes.iter().filter(|node| node.status == ClusterNodeStatus::Alive).count();
        alive.value = SafeText::new(&format!("{up}/{}", cluster.nodes.len()));
        let running: BTreeSet<&Text> = cluster.nodes.iter().filter_map(|node| node.version.as_ref()).collect();
        releases.value = SafeText::new(&running.len().to_string());
        releases.verdict = (running.len() > 1).then(|| (State::Fenced, ctx.t("cluster.mixed_releases")));
        plane.value = ctx.t(match cluster.control_plane {
            ControlPlane::Sharded => "cluster.control_plane_sharded",
            ControlPlane::Unsharded => "cluster.control_plane_unsharded",
            _ => "cluster.control_plane_unknown",
        });
    }
    let columns = ctx.columns([
        ("node.label", false, 0),
        ("common.state", false, 0),
        ("node.release", false, 0),
        ("node.uptime", true, 0),
        ("node.attributes", false, 2),
        ("node.address", false, 1),
        ("node.format", false, 3),
    ]);
    let row = |node: &ClusterNode| {
        let mut state = ctx.state([node.status.word()]);
        if node.unanswered {
            state.text = SafeText::new(&format!("{} {}", state.text, ctx.t("node.unanswered")));
        }
        let attributes: Vec<_> = node.attributes.iter().map(|(name, value)| format!("{name}={value}")).collect();
        Row {
            id: node.name.raw().to_owned(),
            cells: vec![
                shown(&node.name),
                state,
                ctx.known(node.version.as_ref(), shown),
                ctx.known(node.uptime_seconds, |seconds| milliseconds(seconds * 1000)),
                Cell::plain(&attributes.join(" ")),
                ctx.known(node.advertised.as_ref(), shown),
                ctx.known(node.format.as_ref(), |marker| Cell::plain(&marker_text(marker))),
            ],
            opens: None,
        }
    };
    let panel = ctx.panel(ctx.t("cluster.nodes"), &look, |cluster, panel| {
        panel.corner = SafeText::new(&cluster.nodes.len().to_string());
        panel.body = if cluster.nodes.is_empty() {
            ctx.nothing("cluster.no_nodes", None)
        } else {
            Body::Table(Table { columns, rows: cluster.nodes.iter().map(row).collect() })
        };
    });
    Page { figures: vec![alive, releases, plane], ..Page::of(vec![panel]) }
        .asking(vec![Ask::every(10, Question::Cluster)])
}

// the marker a node's data directory carries, in one line
fn marker_text(marker: &FormatMarker) -> String {
    if marker.state != FormatMarkerState::Present {
        return marker.state.to_string();
    }
    let parts = [marker.format.map(|format| format!("v{format}")), marker.written_by.as_ref().map(ToString::to_string)];
    parts.into_iter().flatten().collect::<Vec<_>>().join(" · ")
}

/// The copies of a state machine that are at one version. An upgrade that stops shows as two of these where there was
/// one.
struct Machines<'a> {
    version: &'a MachineVersion,
    copies: Int,
    nodes: Vec<Text>,
}

fn alike<'a>(nodes: &'a [ClusterNode]) -> Vec<Machines<'a>> {
    let mut rows: Vec<Machines<'a>> = Vec::new();
    let all = nodes.iter().flat_map(|node| node.machine_versions.iter().flatten().map(move |version| (node, version)));
    for (node, version) in all {
        let same = |row: &&mut Machines<'_>| {
            let known = row.version;
            (&known.machine, known.effective, known.supported, known.stuck)
                == (&version.machine, version.effective, version.supported, version.stuck)
        };
        match rows.iter_mut().find(same) {
            Some(row) => {
                row.copies += 1;
                if !row.nodes.contains(&node.name) {
                    row.nodes.push(node.name.clone());
                }
            }
            None => rows.push(Machines { version, copies: 1, nodes: vec![node.name.clone()] }),
        }
    }
    rows
}

fn machines(ctx: &Ctx<'_>) -> Panel {
    let look = ctx.store.look::<Cluster>(&Question::Cluster);
    ctx.panel(ctx.t("cluster.machines"), &look, |cluster, panel| {
        let row = |row: Machines<'_>| {
            let MachineVersion { machine, effective, supported, stuck, .. } = row.version;
            let state = match () {
                () if *stuck => "stuck",
                () if effective < supported => "behind",
                () => "current",
            };
            Row {
                id: format!("{} {effective} {supported} {stuck}", machine.raw()),
                cells: vec![
                    shown(machine),
                    int(*effective),
                    int(*supported),
                    ctx.state([state]),
                    int(row.copies),
                    Cell::text(joined(&row.nodes, " ")),
                ],
                opens: None,
            }
        };
        let rows: Vec<_> = alike(&cluster.nodes).into_iter().map(row).collect();
        panel.corner = SafeText::new(&rows.len().to_string());
        panel.body = if rows.is_empty() {
            ctx.nothing("cluster.no_machines", None)
        } else {
            let columns = ctx.columns([
                ("machine.label", false, 0),
                ("machine.effective", true, 0),
                ("machine.supported", true, 0),
                ("common.state", false, 0),
                ("machine.copies", true, 1),
                ("cluster.nodes", false, 2),
            ]);
            Body::Table(Table { columns, rows })
        };
    })
}

fn compatibility(ctx: &Ctx<'_>) -> Page {
    let look = ctx.store.look::<Flags>(&Question::Flags);
    let unmeasured = || ctx.t("common.not_measured").into();
    let segments = |part: fn(&Flags) -> Option<&StateCounts>| {
        look.data.map_or_else(
            || "…".to_owned(),
            |flags| part(flags).map_or_else(unmeasured, |counts| format::int(counts.active + counts.sealed)),
        )
    };
    let floor = look.data.map_or_else(
        || "…".to_owned(),
        |flags| flags.rollback_floor.as_ref().map_or_else(unmeasured, |floor| floor.raw().to_owned()),
    );
    let figures = vec![
        ctx.figure("cluster.rollback_floor", &floor),
        ctx.figure("cluster.batch_segments", &segments(|flags| Some(&flags.segments.as_ref()?.batch))),
        ctx.figure("cluster.record_segments", &segments(|flags| Some(&flags.segments.as_ref()?.record))),
    ];
    let or_dash = |text: SafeText| if text.is_empty() { Cell::plain("-") } else { Cell::text(text) };
    let row = |flag: &Flag| Row {
        id: flag.name.raw().to_owned(),
        cells: vec![
            shown(&flag.name),
            ctx.state([flag.state.word()]),
            int(length(flag.adopted_nodes.len())),
            ctx.known(flag.unsupported_nodes.as_ref(), |nodes| or_dash(joined(nodes, " "))),
            flag.accept_floor.as_ref().map_or_else(|| Cell::plain("-"), shown),
        ],
        opens: None,
    };
    let panel = ctx.panel(ctx.t("cluster.flags"), &look, |flags, panel| {
        panel.corner = SafeText::new(&flags.flags.len().to_string());
        panel.notes.push(ctx.t("cluster.floor_note"));
        panel.body = if flags.flags.is_empty() {
            ctx.nothing("cluster.no_flags", None)
        } else {
            let columns = ctx.columns([
                ("flag.label", false, 0),
                ("common.state", false, 0),
                ("flag.adopted", true, 0),
                ("flag.unsupported", false, 2),
                ("flag.floor", false, 1),
            ]);
            Body::Table(Table { columns, rows: flags.flags.iter().map(row).collect() })
        };
    });
    Page { figures, ..Page::of(vec![panel]) }.asking(vec![Ask::every(10, Question::Flags)])
}

fn ring(ctx: &Ctx<'_>) -> Page {
    let look = ctx.store.look::<Cluster>(&Question::Cluster);
    let none = || Body::Said(vec![Cell::muted(ctx.t("ring.unsharded"))]);
    let ring = ctx.panel(ctx.t("cluster.ring"), &look, |cluster, panel| {
        panel.body = cluster.ring.as_ref().map_or_else(none, |ring| {
            let pending = ring
                .pending
                .as_ref()
                .map_or_else(|| Cell::text(ctx.t("ring.nothing_pending")), |one| shown(&one.vnode));
            Body::Facts(vec![
                (ctx.t("ring.sample"), ctx.state([ring.state.word()])),
                (ctx.t("ring.version"), ctx.known(ring.version, int)),
                (ctx.t("ring.fence"), ctx.known(ring.fence, int)),
                (ctx.t("ring.vnodes"), ctx.known(ring.vnodes, int)),
                (ctx.t("ring.pending"), pending),
            ])
        });
    });
    let lease = ctx.panel(ctx.t("cluster.lease"), &look, |cluster, panel| {
        // what the answer lacks is said once, beside this
        panel.notices.clear();
        panel.body = cluster.lease.as_ref().map_or_else(none, |lease| {
            Body::Facts(vec![
                (ctx.t("ring.sample"), ctx.state([lease.state.word()])),
                (ctx.t("lease.holder"), ctx.known(lease.holder.as_ref(), shown)),
                (ctx.t("ring.fence"), ctx.known(lease.fence, int)),
                (ctx.t("lease.renewal"), ctx.known(lease.renew_at.as_ref(), |at| ctx.time(at))),
                (ctx.t("lease.duration"), ctx.known(lease.duration_ms, milliseconds)),
            ])
        });
    });
    let columns = ctx.columns([
        ("ring.vnode", false, 0),
        ("ring.token", true, 1),
        ("ring.formed_on", false, 0),
        ("common.state", false, 0),
    ]);
    let empty = ctx.nothing("ring.no_vnodes", Some("ring.unsharded"));
    let vnodes = ctx.list(ctx.t("ring.vnodes"), &Question::Vnodes, columns, empty, |vnodes: &[Vnode]| {
        let row = |vnode: &Vnode| Row {
            id: vnode.vnode.raw().to_owned(),
            cells: vec![
                shown(&vnode.vnode),
                int(vnode.token),
                Cell::text(joined(&vnode.seed_nodes, " ")),
                ctx.state([if vnode.formed { "formed" } else { "unconfirmed" }]),
            ],
            opens: None,
        };
        vnodes.iter().map(row).collect()
    });
    Page { rows: vec![vec![ring, lease], vec![vnodes]], ..Page::default() }
        .asking(vec![Ask::every(10, Question::Cluster), Ask::every(30, Question::Vnodes)])
}

fn stream_name(stream: &ProducerStream) -> String {
    format!("{}/{}", stream.node.raw(), format::int(stream.stream_id))
}

fn producers(ctx: &Ctx<'_>) -> Page {
    let list = ctx.store.look::<Listing<ProducerStream>>(&Question::Producers).data;
    let clients = super::counted(list, |list| {
        length(list.rows.iter().map(|stream| &stream.client_ip).collect::<BTreeSet<_>>().len())
    });
    let figures = vec![
        ctx.figure("producer.open_streams", &list.map_or_else(|| "…".to_owned(), |list| format::total(&list.total))),
        ctx.figure("producer.clients", &clients),
    ];
    let columns = ctx.columns([
        ("producer.stream", false, 0),
        ("producer.name", false, 2),
        ("topic.label", false, 0),
        ("range.label", true, 0),
        ("producer.client", false, 1),
        ("producer.in_flight", true, 0),
        ("producer.opened", false, 3),
    ]);
    let empty = ctx.nothing("producer.none", Some("producer.none_hint"));
    let title = ctx.t("cluster.producers");
    let panel = ctx.list(title, &Question::Producers, columns, empty, |streams: &[ProducerStream]| {
        let row = |stream: &ProducerStream| Row {
            id: stream_name(stream),
            cells: vec![
                Cell::plain(&stream_name(stream)),
                stream.label.as_ref().map_or_else(|| Cell::plain("-"), shown),
                shown(&stream.topic),
                int(stream.range),
                shown(&stream.client_ip),
                of(stream.in_flight.appends, stream.window.appends),
                ctx.time(&stream.opened_at),
            ],
            opens: Some(Go::Inside(Place::Stream(stream_name(stream)))),
        };
        streams.iter().map(row).collect()
    });
    Page { figures, ..Page::of(vec![panel]) }.asking(vec![Ask::every(10, Question::Producers)])
}

/// One producer stream.
pub(super) fn stream(ctx: &Ctx<'_>, called: &str) -> Page {
    let look = ctx.store.look::<Listing<ProducerStream>>(&Question::Producers);
    let budget = |budget: &AppendBudget| {
        let values: [(&str, &dyn std::fmt::Display); 2] =
            [("appends", &int(budget.appends).text), ("bytes", &bytes(budget.bytes).text)];
        Cell::text(ctx.fill("producer.budget", &values))
    };
    let title = SafeText::new(&format!("{} {called}", ctx.t("producer.stream")));
    let panel = ctx.panel(title, &look, |list, panel| {
        let Some(stream) = list.rows.iter().find(|stream| stream_name(stream) == called) else {
            panel.body = ctx.nothing("producer.gone", Some("producer.gone_hint"));
            return;
        };
        let acked = stream.acked_sequence.map_or_else(|| Cell::muted(ctx.t("producer.none_acked")), int);
        panel.body = Body::Facts(vec![
            (ctx.t("producer.name"), stream.label.as_ref().map_or_else(|| Cell::plain("-"), shown)),
            (ctx.t("topic.label"), shown(&stream.topic)),
            (ctx.t("range.label"), int(stream.range)),
            (ctx.t("node.label"), shown(&stream.node)),
            (ctx.t("segment.primary"), ctx.known(stream.primary.as_ref(), shown)),
            (ctx.t("producer.client"), shown(&stream.client_ip)),
            (ctx.t("producer.window"), budget(&stream.window)),
            (ctx.t("producer.in_flight"), budget(&stream.in_flight)),
            (ctx.t("producer.next"), int(stream.next_sequence)),
            (ctx.t("producer.acked"), acked),
            (ctx.t("producer.opened"), ctx.time(&stream.opened_at)),
        ]);
    });
    Page { crumbs: vec![SafeText::new(called)], ..Page::of(vec![panel]) }
        .asking(vec![Ask::every(10, Question::Producers)])
}
