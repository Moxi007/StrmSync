import { useEffect, type CSSProperties, type ReactNode } from 'react'
import { createPortal } from 'react-dom'
import { Loader2, X } from 'lucide-react'

export function Switch({
  checked,
  onChange,
  disabled,
  label,
}: {
  checked: boolean
  onChange: (next: boolean) => void
  disabled?: boolean
  label?: string
}) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      aria-label={label}
      className={`ss-switch${checked ? ' is-on' : ''}`}
      disabled={disabled}
      onClick={() => onChange(!checked)}
    >
      <span className="ss-switch-knob" />
    </button>
  )
}

export function Modal({
  title,
  onClose,
  portalTarget,
  children,
  footer,
  maxWidth = 780,
}: {
  title: string
  onClose: () => void
  portalTarget?: HTMLElement | null
  children: ReactNode
  footer?: ReactNode
  maxWidth?: number
}) {
  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => {
      if (ev.key === 'Escape') onClose()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  const target = portalTarget || document.body
  const style: CSSProperties = { maxWidth: `min(${maxWidth}px, calc(100vw - 24px))` }

  return createPortal(
    <div
      className="ss-modal-backdrop"
      onMouseDown={(ev) => {
        if (ev.target === ev.currentTarget) onClose()
      }}
    >
      <div className="ss-modal" role="dialog" aria-modal="true" aria-label={title} style={style}>
        <div className="ss-modal-head">
          <h2 className="ss-modal-title">{title}</h2>
          <button type="button" className="ss-btn ss-btn--ghost ss-btn--icon" onClick={onClose} aria-label="关闭">
            <X size={16} />
          </button>
        </div>
        <div className="ss-modal-body">{children}</div>
        {footer ? <div className="ss-modal-foot">{footer}</div> : null}
      </div>
    </div>,
    target,
  )
}

export function ConfirmDialog({
  title,
  message,
  confirmLabel = '确认',
  danger = false,
  busy = false,
  portalTarget,
  onConfirm,
  onCancel,
}: {
  title: string
  message: ReactNode
  confirmLabel?: string
  danger?: boolean
  busy?: boolean
  portalTarget?: HTMLElement | null
  onConfirm: () => void
  onCancel: () => void
}) {
  return (
    <Modal
      title={title}
      onClose={busy ? () => {} : onCancel}
      portalTarget={portalTarget}
      maxWidth={460}
      footer={
        <>
          <button type="button" className="ss-btn ss-btn--secondary" onClick={onCancel} disabled={busy}>
            取消
          </button>
          <button
            type="button"
            className={`ss-btn ${danger ? 'ss-btn--solid-danger' : 'ss-btn--primary'}`}
            onClick={onConfirm}
            disabled={busy}
          >
            {busy ? <Loader2 size={14} className="ss-spin" /> : null}
            {confirmLabel}
          </button>
        </>
      }
    >
      <div className="ss-confirm-text">{message}</div>
    </Modal>
  )
}

export function Field({
  label,
  hint,
  error,
  children,
  className,
}: {
  label: string
  hint?: ReactNode
  error?: ReactNode
  children: ReactNode
  className?: string
}) {
  return (
    <div className={`ss-field${className ? ` ${className}` : ''}`}>
      <span className="ss-label">{label}</span>
      {children}
      {hint ? <span className="ss-hint">{hint}</span> : null}
      {error ? <span className="ss-field-error">{error}</span> : null}
    </div>
  )
}

export function SettingRow({
  title,
  description,
  control,
}: {
  title: string
  description?: ReactNode
  control: ReactNode
}) {
  return (
    <div className="ss-setting-row">
      <div className="ss-setting-copy">
        <div className="ss-setting-title">{title}</div>
        {description ? <div className="ss-setting-desc">{description}</div> : null}
      </div>
      <div className="ss-setting-control">{control}</div>
    </div>
  )
}

export function SectionHead({
  title,
  description,
  actions,
}: {
  title: string
  description?: ReactNode
  actions?: ReactNode
}) {
  return (
    <div className="ss-section-head">
      <div>
        <h3 className="ss-section-title">{title}</h3>
        {description ? <p className="ss-section-desc">{description}</p> : null}
      </div>
      {actions ? <div className="ss-actions">{actions}</div> : null}
    </div>
  )
}
