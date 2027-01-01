import {
  BoxIcon,
  BuildingIcon,
  CloudIcon,
  DatabaseIcon,
  FlaskConicalIcon,
  GlobeIcon,
  LeafIcon,
  type LucideIcon,
  RocketIcon,
  ServerIcon,
  ShieldIcon,
  StarIcon,
  WrenchIcon,
  ZapIcon,
} from "lucide-react";

const icons: Record<string, LucideIcon> = {
  box: BoxIcon,
  building: BuildingIcon,
  cloud: CloudIcon,
  database: DatabaseIcon,
  flask: FlaskConicalIcon,
  globe: GlobeIcon,
  leaf: LeafIcon,
  rocket: RocketIcon,
  server: ServerIcon,
  shield: ShieldIcon,
  star: StarIcon,
  wrench: WrenchIcon,
  zap: ZapIcon,
};

/** The cluster's icon; a name the console does not carry is drawn as the default. */
export function clusterIcon(name: string | null): LucideIcon {
  return (name && icons[name]) || BoxIcon;
}

/** Whether text on `color`, `#RRGGBB`, reads better dark: the side with the higher contrast. */
export function wantsDarkText(color: string): boolean {
  const [red = 0, green = 0, blue = 0] = [1, 3, 5].map((start) => {
    const channel = Number.parseInt(color.slice(start, start + 2), 16) / 255;
    return channel <= 0.04045 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4;
  });
  const luminance = 0.2126 * red + 0.7152 * green + 0.0722 * blue;
  return (luminance + 0.05) / 0.05 > 1.05 / (luminance + 0.05);
}

/** Shows the cluster's colour in the browser's tab, so production is told from staging without reading. */
export function applyFavicon(color: string | null) {
  const link = document.querySelector<HTMLLinkElement>('link[rel="icon"]');
  if (!link) return;
  const tile = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16"><rect width="16" height="16" rx="4" fill="${color}"/></svg>`;
  link.href = color && /^#[0-9a-f]{6}$/i.test(color) ? `data:image/svg+xml,${encodeURIComponent(tile)}` : "/logo.svg";
}
