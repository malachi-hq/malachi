import { CartesianGrid, Line, LineChart as Lines, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { formatInt, formatTime } from "../../lib/format";
import { useI18n } from "../../lib/i18n";
import { usePreferences } from "../../lib/preferences";

export type LineSeries = { id: string; label: string; color: string; dash?: string };
export type LinePoint = { at: number } & Record<string, number | null>;

/** Lines over time. A stretch nobody measured is a gap in the line, not a zero. */
export function LineChart({
  label,
  series,
  points,
  unit,
}: {
  label: string;
  series: LineSeries[];
  points: LinePoint[];
  unit: string;
}) {
  const { t } = useI18n();
  const { timezone } = usePreferences();
  const clock = (at: number) => formatTime(at, timezone).slice(11, 19);
  const shown = (value: unknown) =>
    typeof value === "number" ? `${formatInt(Math.round(value))} ${unit}` : t("common.not_measured");
  return (
    <figure aria-label={label} className="m-0">
      <div className="h-52" aria-hidden="true">
        <ResponsiveContainer width="100%" height="100%">
          <Lines data={points} margin={{ top: 8, right: 8, bottom: 0, left: 0 }} accessibilityLayer={false}>
            <CartesianGrid vertical={false} stroke="var(--border-default)" />
            <XAxis
              dataKey="at"
              type="number"
              domain={["dataMin", "dataMax"]}
              tickFormatter={clock}
              tickLine={false}
              axisLine={false}
              minTickGap={48}
              tick={{ fill: "var(--muted-foreground)", fontSize: 11 }}
            />
            <YAxis
              width={56}
              tickLine={false}
              axisLine={false}
              allowDecimals={false}
              tickFormatter={(value: number) => formatInt(value)}
              tick={{ fill: "var(--muted-foreground)", fontSize: 11 }}
            />
            <Tooltip
              isAnimationActive={false}
              content={({ active, label: at, payload }) =>
                active ? (
                  <div className="grid gap-1 rounded-md border bg-popover px-3 py-2 text-xs text-popover-foreground shadow-md">
                    <span className="font-mono text-muted-foreground">{clock(Number(at))}</span>
                    {series.map(({ id, label: name }) => (
                      <span key={id} className="font-mono tabular-nums">
                        {name}: {shown(payload?.find((entry) => entry.dataKey === id)?.value)}
                      </span>
                    ))}
                  </div>
                ) : null
              }
            />
            {series.map(({ id, color, dash }) => (
              <Line
                key={id}
                dataKey={id}
                stroke={color}
                strokeWidth={2}
                dot={false}
                isAnimationActive={false}
                connectNulls={false}
                {...(dash ? { strokeDasharray: dash } : {})}
              />
            ))}
          </Lines>
        </ResponsiveContainer>
      </div>
      <figcaption className="mt-2 flex flex-wrap gap-x-5 gap-y-1 text-sm">
        {series.map(({ id, label: name, color, dash }) => (
          <span key={id} className="inline-flex items-center gap-2">
            <svg aria-hidden="true" width="18" height="4">
              <line x1="0" y1="2" x2="18" y2="2" stroke={color} strokeWidth="2" strokeDasharray={dash} />
            </svg>
            {name}
            <span className="font-mono text-muted-foreground tabular-nums">
              {shown(points.findLast((point) => typeof point[id] === "number")?.[id])}
            </span>
          </span>
        ))}
      </figcaption>
    </figure>
  );
}
