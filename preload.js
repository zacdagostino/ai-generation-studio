const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('electronAPI', {
  uploadFiles: (filePaths, options = {}) => ipcRenderer.invoke('upload-files', { filePaths, ...options }),
  uploadBlobs: (files, options = {}) => ipcRenderer.invoke('upload-blobs', { files, ...options }),
  deleteFiles: (paths) => ipcRenderer.invoke('delete-files', paths),
  sendLog: (level, message) => ipcRenderer.send('renderer-log', { level, message }),
  persistBlobFile: (payload) => ipcRenderer.invoke('persist-blob-file', payload),
  recoverLocalStorageArraySnapshot: (storageKey) => ipcRenderer.invoke('recover-localstorage-array-snapshot', storageKey),
  loadSavedProjectsSync: () => ipcRenderer.sendSync('load-saved-projects-sync'),
  persistSavedProjectsSync: (projects = []) => ipcRenderer.sendSync('persist-saved-projects-sync', projects),
  readLocalFile: (filePath) => ipcRenderer.invoke('read-local-file', filePath),
  pathExists: (filePath) => ipcRenderer.invoke('path-exists', filePath),
  cacheRemoteFile: (payload) => ipcRenderer.invoke('cache-remote-file', payload),
  revealInFolder: (filePath) => ipcRenderer.invoke('reveal-in-folder', filePath),
  extractVideoFrames: (payload) => ipcRenderer.invoke('extract-video-frames', payload),
  saveRemoteFile: (payload) => ipcRenderer.invoke('save-remote-file', payload),
  selectImageSaveTarget: (payload) => ipcRenderer.invoke('select-image-save-target', payload),
  getImageSequenceNextIndex: (payload) => ipcRenderer.invoke('get-image-sequence-next-index', payload),
  saveImageFile: (payload) => ipcRenderer.invoke('save-image-file', payload),
  connectKieLogsAccount: () => ipcRenderer.invoke('connect-kie-logs-account'),
  disconnectKieLogsAccount: () => ipcRenderer.invoke('disconnect-kie-logs-account'),
  queryKieLogsPage: (payload) => ipcRenderer.invoke('query-kie-logs-page', payload),
  onKieLogsConnectProgress: (callback) => {
    if (typeof callback !== 'function') return () => {};
    const listener = (_event, data) => callback(data);
    ipcRenderer.on('kie-logs-connect-progress', listener);
    return () => {
      try {
        ipcRenderer.removeListener('kie-logs-connect-progress', listener);
      } catch (_err) {}
    };
  },
  onKieLogsScrapeProgress: (callback) => {
    if (typeof callback !== 'function') return () => {};
    const listener = (_event, data) => callback(data);
    ipcRenderer.on('kie-logs-scrape-progress', listener);
    return () => {
      try {
        ipcRenderer.removeListener('kie-logs-scrape-progress', listener);
      } catch (_err) {}
    };
  },
  downloadYoutubeClip: (payload) => ipcRenderer.invoke('download-youtube-clip', payload),
  onYoutubeDownloadProgress: (callback) =>
    ipcRenderer.on('youtube-download-progress', (_event, data) => callback(data)),
  onTikTokExportProgress: (callback) =>
    ipcRenderer.on('tiktok-export-progress', (_event, data) => callback(data)),
  onTikTokCaptionRenderProgress: (callback) =>
    ipcRenderer.on('tiktok-caption-render-progress', (_event, data) => callback(data)),
  onTikTokZoomRenderProgress: (callback) =>
    ipcRenderer.on('tiktok-zoom-render-progress', (_event, data) => callback(data)),
  onTikTokSfxProgress: (callback) =>
    ipcRenderer.on('tiktok-sfx-render-progress', (_event, data) => callback(data)),
  onTikTokIntroMaskProgress: (callback) =>
    ipcRenderer.on('tiktok-intro-mask-progress', (_event, data) => callback(data)),
  runLocalAlignment: (payload) => ipcRenderer.invoke('run-local-alignment', payload),
  exportTikTokTimeline: (payload) => ipcRenderer.invoke('export-tiktok-timeline', payload),
  cancelTikTokExport: (payload) => ipcRenderer.invoke('cancel-tiktok-export', payload),
  splitAudio: (payload) => ipcRenderer.invoke('split-audio', payload),
  transcribeOpenaiAudio: (payload) => ipcRenderer.invoke('transcribe-openai-audio', payload),
  previewTikTokIntroMask: (payload) => ipcRenderer.invoke('preview-tiktok-intro-mask', payload),
  renderTikTokCaptionedVideo: (payload) => ipcRenderer.invoke('render-tiktok-captioned-video', payload),
  renderTikTokIntroZoomVideo: (payload) => ipcRenderer.invoke('render-tiktok-intro-zoom-video', payload),
  renderTikTokSfxVideo: (payload) => ipcRenderer.invoke('render-tiktok-sfx-video', payload),
  combineTikTokCaptionAndIntroMask: (payload) => ipcRenderer.invoke('combine-tiktok-caption-intro-mask', payload),
  publishSocialPosts: (payload) => ipcRenderer.invoke('publish-social-posts', payload),
  runpodListPods: (payload) => ipcRenderer.invoke('runpod-list-pods', payload),
  runpodListGpuTypes: (payload) => ipcRenderer.invoke('runpod-list-gpu-types', payload),
  runpodAccountStatus: (payload) => ipcRenderer.invoke('runpod-account-status', payload),
  runpodGetPod: (payload) => ipcRenderer.invoke('runpod-get-pod', payload),
  runpodProbeUrl: (payload) => ipcRenderer.invoke('runpod-probe-url', payload),
  runpodCreatePod: (payload) => ipcRenderer.invoke('runpod-create-pod', payload),
  runpodStartPod: (payload) => ipcRenderer.invoke('runpod-start-pod', payload),
  runpodStopPod: (payload) => ipcRenderer.invoke('runpod-stop-pod', payload),
  runpodComfyConnect: (payload) => ipcRenderer.invoke('runpod-comfy-connect', payload),
  runpodComfyMigrateGpu: (payload) => ipcRenderer.invoke('runpod-comfy-migrate-gpu', payload),
  runpodComfyStop: (payload) => ipcRenderer.invoke('runpod-comfy-stop', payload),
  runpodComfyStatus: (payload) => ipcRenderer.invoke('runpod-comfy-status', payload),
  runpodComfyHealth: (payload) => ipcRenderer.invoke('runpod-comfy-health', payload),
  runpodComfyRuntimeLogs: (payload) => ipcRenderer.invoke('runpod-comfy-runtime-logs', payload),
  runpodComfySetWorkflowTemplate: (payload) => ipcRenderer.invoke('runpod-comfy-set-workflow-template', payload),
  runpodComfyWorkflowStatus: (payload) => ipcRenderer.invoke('runpod-comfy-workflow-status', payload),
  runpodComfyOpenWorkflowEditor: (payload) => ipcRenderer.invoke('runpod-comfy-open-workflow-editor', payload),
  runpodComfySaveEditorWorkflowAsApi: (payload) => ipcRenderer.invoke('runpod-comfy-save-editor-workflow-as-api', payload),
  runpodComfyEnsureWorkflowAssets: (payload) => ipcRenderer.invoke('runpod-comfy-ensure-workflow-assets', payload),
  runpodComfyGenerateImage: (payload) => ipcRenderer.invoke('runpod-comfy-generate-image', payload),
  runpodComfyListApiWorkflows: (payload) => ipcRenderer.invoke('runpod-comfy-list-api-workflows', payload),
  runpodComfySelectApiWorkflow: (payload) => ipcRenderer.invoke('runpod-comfy-select-api-workflow', payload),
  runpodComfyPrepareSegments: (payload) => ipcRenderer.invoke('runpod-comfy-prepare-segments', payload),
  runpodComfyGenerateSegment: (payload) => ipcRenderer.invoke('runpod-comfy-generate-segment', payload),
  runpodComfyInterrupt: (payload) => ipcRenderer.invoke('runpod-comfy-interrupt', payload),
  onRunpodComfyProgress: (callback) => {
    if (typeof callback !== 'function') return () => {};
    const listener = (_event, data) => callback(data);
    ipcRenderer.on('runpod-comfy-progress', listener);
    return () => {
      try {
        ipcRenderer.removeListener('runpod-comfy-progress', listener);
      } catch (_err) {}
    };
  },
  runpodStartRemoteTask: (payload) => ipcRenderer.invoke('runpod-start-remote-task', payload),
  runpodStopRemoteTask: (payload) => ipcRenderer.invoke('runpod-stop-remote-task', payload),
  onRunpodRemoteTaskEvent: (callback) => {
    if (typeof callback !== 'function') return () => {};
    const listener = (_event, data) => callback(data);
    ipcRenderer.on('runpod-remote-task-event', listener);
    return () => {
      try {
        ipcRenderer.removeListener('runpod-remote-task-event', listener);
      } catch (_err) {}
    };
  },
  openExternalUrl: (payload) => ipcRenderer.invoke('open-external-url', payload),
  repoKeyringStatus: () => ipcRenderer.invoke('repo-keyring-status'),
  repoKeyringUnlock: (payload) => ipcRenderer.invoke('repo-keyring-unlock', payload),
  repoKeyringSave: (payload) => ipcRenderer.invoke('repo-keyring-save', payload),
  googleDriveAuthStart: (payload) => ipcRenderer.invoke('google-drive-auth-start', payload),
  googleDriveAuthStatus: (payload) => ipcRenderer.invoke('google-drive-auth-status', payload),
  googleDriveListRecentVideos: (payload) => ipcRenderer.invoke('google-drive-list-recent-videos', payload),
  googleDriveDownloadVideo: (payload) => ipcRenderer.invoke('google-drive-download-video', payload),
  onMenuSave: (callback) => ipcRenderer.on('menu-save', () => callback()),
  onAppCloseRequested: (callback) => ipcRenderer.on('app-close-requested', () => callback()),
  respondToAppClose: (allow) => ipcRenderer.send('app-close-response', { allow: !!allow })
});
