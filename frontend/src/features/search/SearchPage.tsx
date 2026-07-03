import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { useLazySearchEnterprisesQuery } from '../../api/belregApi'
import { Spinner } from '../../components/Spinner'

export function SearchPage() {
  const [query, setQuery] = useState('')
  const [trigger, { data, isFetching }] = useLazySearchEnterprisesQuery()

  useEffect(() => {
    if (query.trim().length < 2) return
    const timer = setTimeout(() => trigger(query), 300)
    return () => clearTimeout(timer)
  }, [query, trigger])

  return (
    <div className="page">
      <h1>BelReg — Recherche entreprise</h1>
      <p className="subtitle">Recherchez par nom ou numéro BCE</p>
      <input
        className="search-input"
        type="search"
        placeholder="Nom ou BCE (ex: 0878.065.378)"
        value={query}
        onChange={(e) => setQuery(e.target.value)}
        autoFocus
      />
      {isFetching && <Spinner />}
      {data && data.length > 0 && (
        <ul className="search-results">
          {data.map((r) => (
            <li key={r.enterprise_number}>
              <Link to={`/enterprise/${r.enterprise_number}`}>
                <strong>{r.name ?? r.enterprise_number}</strong>
                <span className="muted">
                  {r.enterprise_number}
                  {r.juridical_form_label && ` — ${r.juridical_form_label}`}
                </span>
              </Link>
            </li>
          ))}
        </ul>
      )}
      {data && data.length === 0 && query.length >= 2 && !isFetching && (
        <p className="muted">Aucun résultat.</p>
      )}
    </div>
  )
}
