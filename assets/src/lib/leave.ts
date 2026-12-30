/** Sends the browser to `address`, outside the console. */
export function leaveFor(address: string) {
  window.location.assign(address);
}
