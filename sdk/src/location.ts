export const LIVE_LOCATION_HINTS = ["wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se", "oc", "afr", "me"] as const;
export type LiveLocationHint = (typeof LIVE_LOCATION_HINTS)[number];
