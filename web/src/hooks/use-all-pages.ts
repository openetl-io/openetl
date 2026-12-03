import type { DescMessage, DescMethodUnary, MessageInitShape, MessageShape } from "@bufbuild/protobuf";
import { useInfiniteQuery } from "@connectrpc/connect-query";
import { useEffect, useMemo } from "react";

/** The most a list's page holds. */
const pageSize = 500;

type Paged = { pageSize?: number; pageToken?: string };

/**
 * Every item of a list, from all its pages: each page after the first is fetched as the one before it arrives.
 * `data` is unset until every page is in.
 */
export function useAllPages<I extends DescMessage, O extends DescMessage, T>(
  method: DescMethodUnary<I, O>,
  input: MessageInitShape<I> & Paged,
  items: (page: MessageShape<O>) => T[],
  options: { refetchInterval?: number; enabled?: boolean } = {},
) {
  // The generic input can't show it has pageToken, which every List request does.
  const q = useInfiniteQuery(method, { ...input, pageSize, pageToken: "" } as never, {
    pageParamKey: "pageToken",
    getNextPageParam: (r: MessageShape<O>) => (r as { nextPageToken?: string }).nextPageToken || undefined,
    ...options,
  } as never);
  const { hasNextPage, isFetchingNextPage, fetchNextPage } = q;
  useEffect(() => {
    if (hasNextPage && !isFetchingNextPage) void fetchNextPage();
  }, [hasNextPage, isFetchingNextPage, fetchNextPage]);
  const data = useMemo(
    () => (q.data && !hasNextPage ? q.data.pages.flatMap((p) => items(p as MessageShape<O>)) : undefined),
    // items only picks a field, so a new one each render changes nothing.
    [q.data, hasNextPage],
  );
  return { data, isPending: q.isPending || (!!q.data && hasNextPage), error: q.error };
}
