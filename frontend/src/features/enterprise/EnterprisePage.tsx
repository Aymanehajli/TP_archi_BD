import { useEffect, useMemo, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { useGetDirigeantsQuery, useGetEnterpriseQuery } from '../../api/belregApi'
import { YearSelector } from '../../components/YearSelector'
import { Spinner } from '../../components/Spinner'
import { RatiosTable } from './RatiosTable'
import { SankeyChart } from './SankeyChart'
import { StatutsList } from './StatutsList'

export function EnterprisePage() {
  const { bce = '' } = useParams()
  const { data, isLoading, error } = useGetEnterpriseQuery(bce)
  const { data: dirigeants, isLoading: loadingDir } = useGetDirigeantsQuery(bce)

  const years = useMemo(
    () => (data?.gold?.years ?? []).map((y) => y.year).sort((a, b) => b - a),
    [data],
  )
  const [selectedYear, setSelectedYear] = useState<number>(0)

  useEffect(() => {
    if (years.length > 0 && !years.includes(selectedYear)) {
      setSelectedYear(years[0])
    }
  }, [years, selectedYear])

  const yearData = useMemo(
    () => data?.gold?.years.find((y) => y.year === selectedYear) ?? null,
    [data, selectedYear],
  )

  if (isLoading) return <Spinner label="Chargement de la fiche..." />
  if (error || !data) return <p className="error">Entreprise introuvable.</p>

  const address = data.addresses[0] as Record<string, string> | undefined

  return (
    <div className="page">
      <Link to="/" className="back-link">← Retour</Link>
      <header className="enterprise-header">
        <h1>{data.name ?? data.enterprise_number}</h1>
        <p className="bce">{data.enterprise_number}</p>
        <div className="badges">
          {data.status_label && <span className="badge">{data.status_label}</span>}
          {data.juridical_form_label && <span className="badge">{data.juridical_form_label}</span>}
        </div>
        {address && (
          <p className="address">
            {[address.Street, address.HouseNumber, address.Zipcode, address.Municipality]
              .filter(Boolean)
              .join(' ')}
          </p>
        )}
      </header>

      <section className="card">
        <h2>Activités NACE</h2>
        <ul>
          {data.activities.map((a, i) => {
            const act = a as Record<string, string>
            return (
              <li key={i}>
                {act.NaceCode} — {act.NaceLabel ?? act.NaceCode}
                {act.ClassificationLabel && ` (${act.ClassificationLabel})`}
              </li>
            )
          })}
        </ul>
      </section>

      <section className="card">
        <h2>Dirigeants</h2>
        {loadingDir && <Spinner />}
        {dirigeants?.dirigeants.length ? (
          <ul>
            {dirigeants.dirigeants.map((d, i) => (
              <li key={i}>
                <strong>{d.name}</strong>
                {d.role && ` — ${d.role}`}
                {d.start_date && <span className="muted"> (depuis {d.start_date})</span>}
              </li>
            ))}
          </ul>
        ) : (
          !loadingDir && <p className="muted">Aucun dirigeant trouvé.</p>
        )}
      </section>

      <section className="card">
        <div className="card-header">
          <h2>Compte de résultats — Sankey</h2>
          {years.length > 0 && (
            <YearSelector
              years={years}
              selected={selectedYear || years[0]}
              onChange={setSelectedYear}
            />
          )}
        </div>
        <SankeyChart yearData={yearData} />
      </section>

      <section className="card">
        <h2>Ratios financiers</h2>
        <RatiosTable years={data.gold?.years ?? []} />
      </section>

      <StatutsList bce={bce} />
    </div>
  )
}
