import type { YearData } from '../../api/belregApi'

interface RatiosTableProps {
  years: YearData[]
}

function fmt(v: number | null | undefined, suffix = '%'): string {
  if (v == null) return 'N/A'
  return `${v.toFixed(1)}${suffix}`
}

function fmtRatio(v: number | null | undefined): string {
  if (v == null) return 'N/A'
  return v.toFixed(2)
}

export function RatiosTable({ years }: RatiosTableProps) {
  if (!years.length) {
    return <p className="muted">Aucun ratio disponible.</p>
  }

  const sorted = [...years].sort((a, b) => a.year - b.year)

  return (
    <table className="ratios-table">
      <thead>
        <tr>
          <th>Ratio</th>
          {sorted.map((y) => (
            <th key={y.year}>{y.year}</th>
          ))}
        </tr>
      </thead>
      <tbody>
        <tr>
          <td>Marge nette (%)</td>
          {sorted.map((y) => (
            <td key={y.year}>{fmt(y.ratios.marge_nette_pct)}</td>
          ))}
        </tr>
        <tr>
          <td>ROE (%)</td>
          {sorted.map((y) => (
            <td key={y.year}>{fmt(y.ratios.roe_pct)}</td>
          ))}
        </tr>
        <tr>
          <td>Ratio de liquidité</td>
          {sorted.map((y) => (
            <td key={y.year}>{fmtRatio(y.ratios.ratio_liquidite)}</td>
          ))}
        </tr>
        <tr>
          <td>Taux endettement (%)</td>
          {sorted.map((y) => (
            <td key={y.year}>{fmt(y.ratios.taux_endettement_pct)}</td>
          ))}
        </tr>
        <tr>
          <td>Chiffre d'affaires</td>
          {sorted.map((y) => (
            <td key={y.year}>{y.ca?.toLocaleString('fr-BE') ?? 'N/A'}</td>
          ))}
        </tr>
        <tr>
          <td>EBIT</td>
          {sorted.map((y) => (
            <td key={y.year}>{y.ebit?.toLocaleString('fr-BE') ?? 'N/A'}</td>
          ))}
        </tr>
      </tbody>
    </table>
  )
}
