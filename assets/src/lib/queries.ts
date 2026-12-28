import {
  QueryClient,
  type UseInfiniteQueryResult,
  type UseQueryResult,
  useInfiniteQuery,
  useQuery,
} from "@tanstack/react-query";
import { useMemo } from "react";
import type { Reads, Total } from "../generated/api";
import { ApiError, type ReadOptions, type ReadPath, read } from "./api";
import { retryAfter } from "./events";

/** What a read says about how much of the cluster it covers. */
export type Coverage = {
  complete?: boolean;
  stale?: boolean;
  sampled_at?: string;
  unanswered_nodes?: string[];
  unsupported_nodes?: string[];
  unanswered_coordinators?: number | bigint;
  membership?: { state: string };
};

/** Asks again only for what may answer next time: no answer, a node not ready, and a budget that refills. */
export function shouldRetry(failures: number, error: unknown): boolean {
  if (failures >= 2 || (error instanceof DOMException && error.name === "AbortError")) return false;
  return !(error instanceof ApiError) || error.status === 429 || error.status >= 500;
}

export function createQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 5000,
        retry: shouldRetry,
        retryDelay: (attempt, error) => retryAfter(error, 1000 * 2 ** attempt),
      },
    },
  });
}

/** The coverage of several pages read one after another: as good as the worst of them. */
export function mergeCoverage(pages: Coverage[]): Coverage {
  const named = (key: "unanswered_nodes" | "unsupported_nodes") => [
    ...new Set(pages.flatMap((page) => page[key] ?? [])),
  ];
  const last = pages.at(-1);
  const membership = pages.find((page) => page.membership)?.membership;
  return {
    complete: last?.complete ?? true,
    stale: pages.some((page) => page.stale),
    unanswered_nodes: named("unanswered_nodes"),
    unsupported_nodes: named("unsupported_nodes"),
    unanswered_coordinators: last?.unanswered_coordinators ?? 0,
    ...(last?.sampled_at ? { sampled_at: last.sampled_at } : {}),
    ...(membership ? { membership } : {}),
  };
}

type Options<P extends ReadPath> = ReadOptions<P> & { every?: number; enabled?: boolean };

/** One read, taken again `every` so many milliseconds while the page is visible, or never again when it is `once`. */
export function useRead<P extends ReadPath>(
  path: P,
  { every, once = false, enabled = true, ...options }: Options<P> & { once?: boolean } = {},
): UseQueryResult<Reads[P]["answer"]> {
  return useQuery({
    // apart from the listing of the same path, whose pages are cached in another shape
    queryKey: ["read", path, options],
    queryFn: ({ signal }) => read(path, options, signal),
    enabled,
    ...(every ? { refetchInterval: every } : {}),
    ...(once ? { staleTime: Number.POSITIVE_INFINITY } : {}),
  });
}

type PagedPath = {
  [P in ReadPath]: Reads[P]["answer"] extends { next_page_token: string; total: Total } ? P : never;
}[ReadPath];
type Page<P extends PagedPath> = Reads[P]["answer"] & { next_page_token: string; total: Total };
type RowsKey<P extends PagedPath> = {
  [K in keyof Reads[P]["answer"]]: Reads[P]["answer"][K] extends Array<object> ? K : never;
}[keyof Reads[P]["answer"]];
type RowOf<P extends PagedPath, K extends RowsKey<P>> = Reads[P]["answer"][K] extends Array<infer Row> ? Row : never;

export type Listing<Row> = {
  rows: Row[];
  total: Total;
  coverage: Coverage;
  hasMore: boolean;
};

export type ListingQuery<Row> = Pick<
  UseInfiniteQueryResult,
  "error" | "isFetching" | "isFetchingNextPage" | "fetchNextPage" | "refetch" | "dataUpdatedAt"
> & { data: Listing<Row> | undefined };

/** A listing the server pages with a token, as one list of the pages read so far. */
export function useListing<P extends PagedPath, K extends RowsKey<P>>(
  path: P,
  rowsKey: K,
  { every, enabled = true, ...options }: Options<P> = {},
): ListingQuery<RowOf<P, K>> {
  const query = useInfiniteQuery({
    queryKey: ["listing", path, options],
    queryFn: async ({ pageParam, signal }) => {
      const paged = { ...options, query: { ...options.query, page_token: pageParam } } as ReadOptions<P>;
      return (await read(path, paged, signal)) as Page<P>;
    },
    initialPageParam: "",
    getNextPageParam: (page: Page<P>) => page.next_page_token || undefined,
    enabled,
    // A refresh reads every page again, so a long list refreshes less often.
    refetchInterval: ({ state }) => (every ? every * Math.max(1, state.data?.pages.length ?? 1) : false),
  });
  const { error, isFetching, isFetchingNextPage, fetchNextPage, refetch, dataUpdatedAt, hasNextPage } = query;
  const pages = query.data?.pages;
  const data = useMemo(() => {
    const last = pages?.at(-1);
    if (!pages || !last) return undefined;
    return {
      rows: pages.flatMap((page) => page[rowsKey] as RowOf<P, K>[]),
      total: last.total,
      coverage: mergeCoverage(pages),
      hasMore: hasNextPage,
    };
  }, [pages, rowsKey, hasNextPage]);
  return { data, error, isFetching, isFetchingNextPage, fetchNextPage, refetch, dataUpdatedAt };
}

/** A read that comes whole, as the listing the tables take. */
export function useRows<T extends object, Row>(
  { data, error, isFetching, refetch, dataUpdatedAt }: UseQueryResult<T>,
  rowsOf: (data: T) => Row[],
): ListingQuery<Row> {
  const listing = useMemo(() => {
    if (!data) return undefined;
    const rows = rowsOf(data);
    const coverage: Coverage = data;
    const missing = [coverage.unanswered_nodes, coverage.unsupported_nodes].some((nodes) => nodes?.length);
    const total: Total = { count: rows.length, relation: missing ? "gte" : "eq" };
    return { rows, total, coverage, hasMore: false };
  }, [data, rowsOf]);
  return {
    data: listing,
    error,
    isFetching,
    isFetchingNextPage: false,
    fetchNextPage: refetch as ListingQuery<Row>["fetchNextPage"],
    refetch: refetch as ListingQuery<Row>["refetch"],
    dataUpdatedAt,
  };
}
