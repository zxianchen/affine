import '@affine/core/bootstrap/browser';
import '@affine/core/bootstrap/cleanup';
import '@affine/component/theme';

// Expose base URL for backup; prefer runtime/window and Vite env.
// In dev, default to backend at 8888 to avoid same-origin relative path.
(() => {
  const w = window as any;
  const runtime = w.BACKUP_BASE_URL;
  const stored = (() => {
    try {
      return localStorage.getItem('BACKUP_BASE_URL') || undefined;
    } catch {
      return undefined;
    }
  })();
  const vite = (import.meta as any).env?.VITE_BACKUP_BASE_URL;
  const isDev = !!(import.meta as any).env?.DEV;
  const fallback = isDev ? 'http://localhost:8888/api/backup' : '/api/backup';
  w.BACKUP_BASE_URL = runtime || stored || vite || fallback;
})();
