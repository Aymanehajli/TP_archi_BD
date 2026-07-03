import { BrowserRouter, Route, Routes } from 'react-router-dom'
import { EnterprisePage } from './features/enterprise/EnterprisePage'
import { SearchPage } from './features/search/SearchPage'

export function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<SearchPage />} />
        <Route path="/enterprise/:bce" element={<EnterprisePage />} />
      </Routes>
    </BrowserRouter>
  )
}
