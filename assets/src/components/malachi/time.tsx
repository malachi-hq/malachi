import { formatTime } from "../../lib/format";
import { usePreferences } from "../../lib/preferences";

/** A moment, absolute and in the timezone the reader chose. */
export function Time({ value }: { value: string | number }) {
  const { timezone } = usePreferences();
  return (
    <time dateTime={formatTime(value, "utc")} className="font-mono text-xs whitespace-nowrap tabular-nums">
      {formatTime(value, timezone)}
    </time>
  );
}
