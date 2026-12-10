export async function request(path, method = 'GET', data) {
  const options = { method, cache: 'no-store' };
  if (data instanceof Uint8Array) {
    options.body = data;
  } else if (data !== undefined) {
    options.headers = { 'Content-Type': 'application/json' };
    options.body = JSON.stringify(data);
  }
  const response = await fetch(`/cw/${path}`, options);
  if (!response.ok) {
    const info = await response.json().catch(() => ({}));
    throw new Error(info.message || `请求失败（${response.status}）`);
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
