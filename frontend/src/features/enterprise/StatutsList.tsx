import { useCallback, useState } from 'react'
import { Spinner } from '../../components/Spinner'
import type { StatutDocument } from '../../api/belregApi'

interface StatutsListProps {
  bce: string
}

export function StatutsList({ bce }: StatutsListProps) {
  const [statuts, setStatuts] = useState<StatutDocument[]>([])
  const [loading, setLoading] = useState(false)
  const [started, setStarted] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const loadStatuts = useCallback(() => {
    setLoading(true)
    setStarted(true)
    setError(null)
    setStatuts([])

    const source = new EventSource(`/api/enterprises/${bce}/statuts`)

    source.addEventListener('document', (event) => {
      const doc = JSON.parse(event.data) as StatutDocument
      setStatuts((prev) => [...prev, doc])
    })

    source.addEventListener('error', (event) => {
      if (event instanceof MessageEvent) {
        const doc = JSON.parse(event.data)
        setError(doc.title || 'Erreur scraping')
      }
    })

    source.addEventListener('done', () => {
      setLoading(false)
      source.close()
    })

    source.onerror = () => {
      setLoading(false)
      source.close()
    }
  }, [bce])

  return (
    <section className="card">
      <div className="card-header">
        <h2>Statuts notariaux</h2>
        {!started && (
          <button type="button" onClick={loadStatuts}>
            Charger les statuts
          </button>
        )}
      </div>
      {loading && <Spinner label="Chargement des statuts en cours..." />}
      {error && <p className="error">{error}</p>}
      {statuts.length > 0 && (
        <ul className="statuts-list">
          {statuts.map((s, i) => (
            <li key={s.document_id ?? i}>
              <strong>{s.title ?? 'Document'}</strong>
              {s.date && <span className="muted"> — {s.date}</span>}
              {s.url && (
                <a href={s.url} target="_blank" rel="noreferrer">
                  {' '}Voir
                </a>
              )}
            </li>
          ))}
        </ul>
      )}
      {started && !loading && statuts.length === 0 && !error && (
        <p className="muted">Aucun statut trouvé.</p>
      )}
    </section>
  )
}
