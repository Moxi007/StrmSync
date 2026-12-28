import { createRoot } from 'react-dom/client'
import App from './App'
import { createIframeBridge } from './bridge'
import './styles.css'

const container = document.getElementById('root')
if (container) {
  const bridge = createIframeBridge()
  const root = createRoot(container)
  root.render(<App bridge={bridge} portalTarget={document.body} />)
}
