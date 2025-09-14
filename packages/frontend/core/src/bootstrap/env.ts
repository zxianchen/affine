import '@affine/env/constant';
import '../types/types.d.ts';

import { setupGlobal } from '@affine/env/global';

setupGlobal();

// Global backup base URL bootstrap for all editions (web/desktop/mobile)
(() => {
  try {
    const w = window as any;
    if (!w.BACKUP_BASE_URL) {
      const vite = (import.meta as any)?.env?.VITE_BACKUP_BASE_URL;
      const fallback = BUILD_CONFIG.debug
        ? 'http://localhost:8888/api/backup'
        : '/api/backup';
      w.BACKUP_BASE_URL = vite || fallback;
    }
  } catch {
    // ignore
  }
})();
