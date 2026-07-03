import { createApi, fetchBaseQuery } from '@reduxjs/toolkit/query/react'

export interface SearchResult {
  enterprise_number: string
  name: string | null
  status: string | null
  juridical_form_label: string | null
}

export interface YearRatios {
  marge_nette_pct: number | null
  roe_pct: number | null
  ratio_liquidite: number | null
  taux_endettement_pct: number | null
}

export interface YearData {
  year: number
  ca: number | null
  marge_brute: number | null
  ebit: number | null
  resultat_net: number | null
  tresorerie: number | null
  dettes_financieres: number | null
  fonds_propres: number | null
  capital_souscrit: number | null
  ratios: YearRatios
}

export interface GoldData {
  enterprise_number: string
  years: YearData[]
  schema_type: string | null
}

export interface EnterpriseFiche {
  enterprise_number: string
  name: string | null
  status: string | null
  status_label: string | null
  juridical_form_label: string | null
  juridical_situation_label: string | null
  start_date: string | null
  addresses: Record<string, unknown>[]
  activities: Record<string, unknown>[]
  gold: GoldData | null
}

export interface Dirigeant {
  name: string | null
  role: string | null
  start_date: string | null
  end_date: string | null
}

export interface DirigeantsResponse {
  enterprise_number: string
  dirigeants: Dirigeant[]
  cached: boolean
}

export interface StatutDocument {
  document_id?: string
  title?: string
  date?: string
  url?: string
  type?: string
}

export const api = createApi({
  reducerPath: 'belregApi',
  baseQuery: fetchBaseQuery({ baseUrl: '/api' }),
  endpoints: (builder) => ({
    searchEnterprises: builder.query<SearchResult[], string>({
      query: (q) => `/search?q=${encodeURIComponent(q)}`,
    }),
    getEnterprise: builder.query<EnterpriseFiche, string>({
      query: (bce) => `/enterprises/${bce}`,
    }),
    getDirigeants: builder.query<DirigeantsResponse, string>({
      query: (bce) => `/enterprises/${bce}/dirigeants`,
    }),
  }),
})

export const {
  useSearchEnterprisesQuery,
  useLazySearchEnterprisesQuery,
  useGetEnterpriseQuery,
  useGetDirigeantsQuery,
} = api
