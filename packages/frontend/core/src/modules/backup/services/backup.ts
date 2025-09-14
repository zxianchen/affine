import type { BlobStorage, DocStorage } from '@affine/nbstore';
import { encodeStateAsUpdate, applyUpdate, Doc as YDoc, Map as YMap, Array as YArray } from 'yjs';

import type { Workspace, WorkspacesService } from '../../workspace';

type RestoreSummary = {
  workspaceId: string;
  created: boolean;
};

type DocListItem = { id: string; updatedAt?: string };
type BlobListItem = { key: string; size?: number; updatedAt?: string };

export interface BackupServiceOptions {
  baseUrl: string;
  remoteWorkspaceId?: string;
}

export class BackupService {
  private readonly disposers: Array<() => void> = [];
  private readonly timers: Array<() => void> = [];
  private readonly pendingDocUploads = new Map<string, number>();
  private readonly mirroredBlobKeys = new Set<string>();
  private isSyncing = false;

  constructor(
    private readonly workspacesService: WorkspacesService,
    private readonly options: BackupServiceOptions
  ) {}

  async ensureDefaultWorkspaceAndRestore(): Promise<RestoreSummary | null> {
    const list = this.workspacesService.list.workspaces$.value;
    if (list.length > 0) return null;

    const remoteId = this.options.remoteWorkspaceId ?? 'default';

    const meta = await this.workspacesService.create(
      'local',
      async (
        docCollection: Workspace,
        blobStorage: BlobStorage,
        docStorage: DocStorage
      ) => {
        docCollection.meta.initialize();
        docCollection.doc.getMap('meta').set('name', 'My Workspace');

        const docs = await this.fetchDocList(remoteId).catch(() => []);
        for (const item of docs) {
          const bin = await this.fetchDoc(remoteId, item.id).catch(() => null);
          if (bin) {
            const targetDocId = item.id === remoteId ? docCollection.doc.guid : item.id;
            await docStorage.pushDocUpdate({ docId: targetDocId, bin });
          }
        }

        const blobs = await this.fetchBlobList(remoteId).catch(() => []);
        for (const item of blobs) {
          const blob = await this.fetchBlob(remoteId, item.key).catch(
            () => null
          );
          if (blob) {
            await blobStorage.set({
              key: item.key,
              data: new Uint8Array(await blob.arrayBuffer()),
              mime: blob.type,
            });
          }
        }
      }
    );

    return { workspaceId: meta.id, created: true };
  }

  watchAndBackup(workspaceId: string): void {
    const remoteId = this.options.remoteWorkspaceId ?? 'default';
    const opened = this.workspacesService.openByWorkspaceId(workspaceId);
    if (!opened) return;
    const { workspace, dispose } = opened;
    this.disposers.push(dispose);

    // Initial one-time merge from remote into local on startup
    void this.mergeFromRemote(remoteId, workspace).catch(() => undefined);

    // Proactively publish current root doc snapshot to remote to ensure root exists
    try {
      const rootBin = encodeStateAsUpdate(workspace.docCollection.doc);
      void this.putDoc(remoteId, remoteId, rootBin).catch(() => undefined);
    } catch {}

    const unsubscribeDoc = workspace.engine.doc.storage.subscribeDocUpdate(
      update => {
        const docId = update.docId;
        const existing = this.pendingDocUploads.get(docId);
        if (existing) {
          clearTimeout(existing);
        }
        const handle = window.setTimeout(async () => {
          try {
            const remoteDocId = docId === workspace.id ? remoteId : docId;
            // Prefer full merged snapshot from local storage
            let full: Uint8Array | null = null;
            try {
              const record = await (workspace.engine.doc.storage as any).getDoc(
                docId
              );
              full = record?.bin ?? null;
            } catch {}
            const bin = full ?? update.bin;
            await this.putDoc(remoteId, remoteDocId, bin);
          } catch (err) {
            console.error('[backup] doc upload failed', docId, err);
          } finally {
            this.pendingDocUploads.delete(docId);
          }
        }, 1000);
        this.pendingDocUploads.set(docId, handle);
      }
    );
    this.disposers.push(unsubscribeDoc);

    // Fire a lightweight connectivity check to backend (doc list)
    void this.fetchDocList(remoteId).catch(() => undefined);

    const interval = window.setInterval(() => {
      workspace.engine.blob.storage
        .list()
        .then(async list => {
          for (const item of list) {
            if (this.mirroredBlobKeys.has(item.key)) continue;
            const rec = await workspace.engine.blob
              .get(item.key)
              .catch(() => null);
            if (rec) {
              await this.putBlob(remoteId, rec.key, rec.data, rec.mime).catch(
                err => console.error('[backup] blob upload failed', err)
              );
              this.mirroredBlobKeys.add(item.key);
            }
          }
        })
        .catch(() => undefined);
    }, 15000);
    this.timers.push(() => clearInterval(interval));

    // Also run one immediate blob mirror scan once at start
    workspace.engine.blob.storage
      .list()
      .then(async list => {
        for (const item of list) {
          if (this.mirroredBlobKeys.has(item.key)) continue;
          const rec = await workspace.engine.blob
            .get(item.key)
            .catch(() => null);
          if (rec) {
            await this.putBlob(remoteId, rec.key, rec.data, rec.mime).catch(
              () => undefined
            );
            this.mirroredBlobKeys.add(item.key);
          }
        }
      })
      .catch(() => undefined);
  }

  private async mergeFromRemote(
    remoteId: string,
    workspace: any
  ): Promise<void> {
    try {
      // merge docs: system first (db$*), then pages, then root
      const docs = await this.fetchDocList(remoteId).catch(() => []);
      if (docs.length) {
        const systemIds = docs.map(d => d.id).filter(id => id.startsWith('db$'));
        const pageIds = docs
          .map(d => d.id)
          .filter(id => id !== remoteId && !id.startsWith('db$'));
        const ordered = [...systemIds, ...pageIds, remoteId];

        for (const id of ordered) {
          const bin = await this.fetchDoc(remoteId, id).catch(() => null);
          if (!bin) continue;
          const targetDocId = id === remoteId ? workspace.id : id;
          await workspace.engine.doc.storage.pushDocUpdate({
            docId: targetDocId,
            bin,
          });
          if (id !== remoteId && !id.startsWith('db$')) {
            try {
              workspace.engine.doc.addPriority(targetDocId, 50);
            } catch {}
          }
        }
      }
      // Ensure local root doc exists even if remote list missed it (safety)
      try {
        // @ts-ignore getDoc exists on storage
        const rootExisting = await workspace.engine.doc.storage.getDoc(
          workspace.id
        );
        if (!rootExisting) {
          const bin = await this.fetchDoc(remoteId, remoteId).catch(
            () => null
          );
          if (bin) {
            await workspace.engine.doc.storage.pushDocUpdate({
              docId: workspace.id,
              bin,
            });
          }
        }
      } catch {}
      // merge missing blobs
      const remoteBlobs = await this.fetchBlobList(remoteId).catch(() => []);
      if (remoteBlobs.length) {
        for (const b of remoteBlobs) {
          const existing = await workspace.engine.blob
            .get(b.key)
            .catch(() => null);
          if (!existing) {
            const blob = await this.fetchBlob(remoteId, b.key).catch(
              () => null
            );
            if (blob) {
              await workspace.engine.blob.set({
                key: b.key,
                data: new Uint8Array(await blob.arrayBuffer()),
                mime: blob.type,
              });
            }
          }
        }
      }
      // ensure pages index exists in root doc (modify offline copy to avoid mutation warnings)
      try {
        // read current root snapshot
        const existing = await (workspace.engine.doc.storage as any).getDoc(
          workspace.id
        );
        const offlineRoot = new YDoc({ guid: workspace.id });
        if (existing?.bin) {
          applyUpdate(offlineRoot, existing.bin);
        }
        const meta = offlineRoot.getMap('meta');
        let pages = meta.get('pages') as YArray<YMap<string>> | undefined;
        if (!pages) {
          pages = new (YArray as any)();
          meta.set('pages', pages as any);
        }
        const existingIds = new Set<string>();
        try {
          (pages as any).forEach((m: YMap<string>) => {
            const id = (m as any).get('id');
            if (id) existingIds.add(id);
          });
        } catch {}
        const candidates = (docs || [])
          .map(d => d.id)
          .filter(id => id !== remoteId && !id.startsWith('db$'));
        let changed = false;
        for (const id of candidates) {
          if (!existingIds.has(id)) {
            const m = new (YMap as any)();
            m.set('id', id);
            (pages as any).push([m]);
            changed = true;
          }
        }
        if (changed) {
          await workspace.engine.doc.storage.pushDocUpdate({
            docId: workspace.id,
            bin: encodeStateAsUpdate(offlineRoot),
          });
        }
      } catch {}

      // ensure doc properties exist for all pages (title fallback), modify offline and push
      try {
        const propsId = 'db$docProperties';
        const existingProps = await (workspace.engine.doc.storage as any).getDoc(
          propsId
        );
        const propsDoc = new YDoc({ guid: propsId });
        if (existingProps?.bin) applyUpdate(propsDoc, existingProps.bin);
        const pagesIds = (docs || [])
          .map(d => d.id)
          .filter(id => id !== remoteId && !id.startsWith('db$'));
        let changed = false;
        for (const id of pagesIds) {
          const m = propsDoc.getMap(id) as any;
          if (!m.get('id')) {
            m.set('id', id);
            if (!m.get('title')) m.set('title', 'Untitled');
            changed = true;
          }
        }
        if (changed) {
          await workspace.engine.doc.storage.pushDocUpdate({
            docId: propsId,
            bin: encodeStateAsUpdate(propsDoc),
          });
        }
      } catch {}
    } catch {
      // ignore merge failures; backup will still run
    }
  }

  dispose(): void {
    for (const d of this.disposers.splice(0)) {
      try {
        d();
      } catch {}
    }
    for (const t of this.timers.splice(0)) {
      try {
        t();
      } catch {}
    }
    for (const [, handle] of this.pendingDocUploads) clearTimeout(handle);
    this.pendingDocUploads.clear();
  }

  // Public: manual sync (diff + merge)
  async syncNow(workspaceId: string): Promise<void> {
    if (this.isSyncing) return;
    this.isSyncing = true;
    try {
      const remoteId = this.options.remoteWorkspaceId ?? 'default';
      const opened = this.workspacesService.openByWorkspaceId(workspaceId);
      if (!opened) return;
      const { workspace, dispose } = opened;
      try {
        // ensure connections
        await (workspace.engine.doc.storage.connection as any).waitForConnected?.();
        await (workspace.engine.blob.storage.connection as any).waitForConnected?.();

        // fetch remote list
        const list = await this.fetchDocList(remoteId).catch(() => []);
        // order: system -> pages -> root
        const systemIds = list.map(d => d.id).filter(id => id.startsWith('db$'));
        const pageIds = list
          .map(d => d.id)
          .filter(id => id !== remoteId && !id.startsWith('db$'));
        const ordered = [...systemIds, ...pageIds, remoteId];

        for (const id of ordered) {
          // local/remote mapping for root
          const localId = id === remoteId ? workspace.id : id;
          // compare timestamps if available
          let shouldPull = true;
          try {
            const remoteUpdatedAt = list.find(d => d.id === id)?.updatedAt;
            // @ts-ignore
            const localTs = await workspace.engine.doc.storage.getDocTimestamp?.(localId);
            if (remoteUpdatedAt && localTs?.timestamp instanceof Date) {
              shouldPull = new Date(remoteUpdatedAt).getTime() > localTs.timestamp.getTime();
            }
          } catch {}
          if (!shouldPull) continue;
          const bin = await this.fetchDoc(remoteId, id).catch(() => null);
          if (!bin) continue;
          await workspace.engine.doc.storage.pushDocUpdate({ docId: localId, bin });
        }

        // optional: blob missing
        try {
          const remoteBlobs = await this.fetchBlobList(remoteId).catch(() => []);
          const localBlobs = await workspace.engine.blob.storage.list().catch(() => []);
          const localSet = new Set(localBlobs.map((b: any) => b.key));
          for (const b of remoteBlobs) {
            if (!localSet.has(b.key)) {
              const blob = await this.fetchBlob(remoteId, b.key).catch(() => null);
              if (blob) {
                await workspace.engine.blob.set({
                  key: b.key,
                  data: new Uint8Array(await blob.arrayBuffer()),
                  mime: blob.type,
                });
              }
            }
          }
        } catch {}
      } finally {
        dispose();
      }
    } finally {
      this.isSyncing = false;
    }
  }

  // Public: auto pull on focus/visible
  installAutoPull(workspaceId: string): void {
    const onMaybeSync = () => {
      if (document.visibilityState === 'visible') {
        void this.syncNow(workspaceId);
      }
    };
    window.addEventListener('focus', onMaybeSync);
    document.addEventListener('visibilitychange', onMaybeSync);
    this.disposers.push(() => window.removeEventListener('focus', onMaybeSync));
    this.disposers.push(() => document.removeEventListener('visibilitychange', onMaybeSync));
  }

  private async fetchDocList(workspaceId: string): Promise<DocListItem[]> {
    const res = await fetch(
      `${this.options.baseUrl}/workspaces/${workspaceId}/docs`,
      { headers: { Accept: 'application/json' } }
    );
    if (!res.ok) return [];
    return (await res.json()) as DocListItem[];
  }

  private async fetchDoc(
    workspaceId: string,
    docId: string
  ): Promise<Uint8Array | null> {
    const res = await fetch(
      `${this.options.baseUrl}/workspaces/${workspaceId}/docs/${docId}`,
      { headers: { Accept: 'application/octet-stream' } }
    );
    if (!res.ok) return null;
    const buf = await res.arrayBuffer();
    return new Uint8Array(buf);
  }

  private async fetchBlobList(workspaceId: string): Promise<BlobListItem[]> {
    const res = await fetch(
      `${this.options.baseUrl}/workspaces/${workspaceId}/blobs`,
      { headers: { Accept: 'application/json' } }
    );
    if (!res.ok) return [];
    return (await res.json()) as BlobListItem[];
  }

  private async fetchBlob(
    workspaceId: string,
    key: string
  ): Promise<Blob | null> {
    const res = await fetch(
      `${this.options.baseUrl}/workspaces/${workspaceId}/blobs/${encodeURIComponent(
        key
      )}`,
      { headers: { 'x-affine-version': BUILD_CONFIG.appVersion } }
    );
    if (!res.ok) return null;
    return await res.blob();
  }

  private async putDoc(
    workspaceId: string,
    docId: string,
    bin: Uint8Array
  ): Promise<void> {
    await fetch(
      `${this.options.baseUrl}/workspaces/${workspaceId}/docs/${docId}`,
      {
        method: 'PUT',
        headers: { 'content-type': 'application/octet-stream' },
        body: bin,
      }
    );
  }

  private async putBlob(
    workspaceId: string,
    key: string,
    data: Uint8Array,
    mime: string
  ): Promise<void> {
    await fetch(
      `${this.options.baseUrl}/workspaces/${workspaceId}/blobs/${encodeURIComponent(
        key
      )}`,
      {
        method: 'PUT',
        headers: { 'content-type': mime || 'application/octet-stream' },
        body: data,
      }
    );
  }
}
