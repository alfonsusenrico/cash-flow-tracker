export const queryKeys = {
  accounts: ["accounts"] as const,
  /** Under the accounts key, so a new or archived account also refreshes the saved order. */
  accountLayout: (grouping: string) => ["accounts", "layout", grouping] as const,
  categories: ["categories"] as const,
  categoryManagement: ["categories", "management"] as const,
  goals: ["goals"] as const,
  obligations: ["obligations"] as const,
  /** Paid-off debts too (Target & Tagihan's "Sudah lunas"); under `obligations`, so every debt change refreshes it. */
  obligationsWithArchived: ["obligations", "with-archived"] as const,
  pulse: ["pulse"] as const,
  insights: ["insights"] as const,
  transactions: {
    all: ["transactions"] as const,
    ledger: (params?: string) => ["transactions", "ledger", params ?? ""] as const,
    recent: (from: string) => ["transactions", "recent", from] as const,
    detail: (id: string) => ["transactions", "detail", id] as const,
    /** A credit account's overview for a window; under `transactions` so every ledger change refreshes it. */
    creditOverview: (accountId: string, window: string) => ["transactions", "credit-overview", accountId, window] as const,
    /** Credit bills across accounts for one request path; a payment or purchase changes them. */
    creditBills: (path: string) => ["transactions", "credit-bills", path] as const,
  },
  dashboard: {
    all: ["dashboard"] as const,
    overview: (timeframe?: string, offset?: number) =>
      ["dashboard", "overview", timeframe ?? "cycle", offset ?? 0] as const,
    analytics: (timeframe?: string, offset?: number) =>
      ["dashboard", "analytics", timeframe ?? "cycle", offset ?? 0] as const,
    netWorth: ["dashboard", "net-worth"] as const,
    cycleSummary: ["dashboard", "cycle-summary"] as const,
    recurringCharges: ["dashboard", "recurring-charges"] as const,
    questionRate: (weeks: number) => ["dashboard", "question-rate", weeks] as const,
  },
  recurring: {
    all: ["recurring"] as const,
    payroll: ["recurring", "payroll"] as const,
    pending: ["recurring", "pending"] as const,
  },
  auth: {
    all: ["auth"] as const,
    me: ["auth", "me"] as const,
    apiKey: ["auth", "api-key"] as const,
    currencyRates: ["auth", "currency-rates"] as const,
  },
  review: {
    all: ["review"] as const,
    queue: ["review", "queue"] as const,
    summary: ["review", "summary"] as const,
    suggestions: ["review", "suggestions"] as const,
    suggestionRun: ["review", "suggestions", "run"] as const,
  },
  reports: {
    all: ["reports"] as const,
    monthly: (basis: string, startDate: string | null) => ["reports", "monthly", basis, startDate ?? "latest"] as const,
    periods: (basis: string) => ["reports", "periods", basis] as const,
    comparison: (basis: string, startDate: string | null) => ["reports", "comparison", basis, startDate ?? "latest"] as const,
    latest: ["reports", "latest"] as const,
  },
  classificationGaps: (from: string | null, to: string | null) => ["classification", "gaps", from ?? "", to ?? ""] as const,
  notificationAliases: ["notification-aliases"] as const,
  senderAliases: ["sender-aliases"] as const,
  accountLinks: (accountId?: string) => ["account-links", accountId ?? "all"] as const,
  testSessions: {
    all: ["test-sessions"] as const,
    list: ["test-sessions", "list"] as const,
    current: ["test-sessions", "current"] as const,
    events: (id: string) => ["test-sessions", "events", id] as const,
  },
  devices: ["devices"] as const,
  habits: {
    list: ["habits", "list"] as const,
  },
  /** Shared bills and their people (split-bill). */
  splitBills: {
    all: ["split-bills"] as const,
    list: ["split-bills", "list"] as const,
    people: ["split-bills", "people"] as const,
    detail: (id: string) => ["split-bills", "detail", id] as const,
    /** Read again whenever the bill is saved, so they carry its version. */
    messages: (id: string, version: number) => ["split-bills", "messages", id, version] as const,
    repayments: (id: string, version: number) => ["split-bills", "repayments", id, version] as const,
  },
  /** The owner's tags (transaction-tags); a save that creates a tag, and every tag change, invalidates `all`. */
  tags: {
    all: ["tags"] as const,
    list: (includeArchived: boolean) => ["tags", "list", includeArchived ? "with-archived" : "active"] as const,
  },
} as const;
