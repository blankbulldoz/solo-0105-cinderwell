export async function request(path, method = 'GET', data, headers) {
  const options = { method, cache: 'no-store' };
  if (data instanceof Uint8Array) {
    options.body = data;
    if (headers) options.headers = headers;
  } else if (data !== undefined) {
    options.headers = { 'Content-Type': 'application/json', ...(headers || {}) };
    options.body = JSON.stringify(data);
  } else if (headers) {
    options.headers = headers;
  }
  const response = await fetch(`/cw/${path}`, options);
  if (!response.ok) {
    const info = await response.json().catch(() => ({}));
    const error = new Error(info.message || `请求失败（${response.status}）`);
    error.status = response.status;
    error.details = info;
    throw error;
  }
  return response.headers.get('Content-Type')?.startsWith('application/json')
    ? response.json() : response.blob();
}

export function save(blob, ticket) {
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = `cw-${ticket.id.slice(0, 10)}.bin`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
