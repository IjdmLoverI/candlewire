Build notes for the files in this folder (not part of the upstream notice).

lightweight-charts.js is dist/lightweight-charts.standalone.production.js from the npm package
lightweight-charts@5.4.0, unmodified. The package checksum was compared with the npm registry:
sha512-DElrN5H4pUYve0///f+BlhfIZpR9jrBuFp/ti+sawcJZld/0Jy3ydlBg2iDExfYUKP7qyeAkrQtlDuhlMd8LKw==

The library adds one <style> element for its logo. The page's Content-Security-Policy allows exactly that
style by its sha256 hash (set in src/api.rs). The hash belongs to version 5.4.0; the browser tests fail on
any CSP error, so an update without the new hash is noticed.

The TradingView attribution logo on the chart is left switched on, and the page footer links to
tradingview.com and carries the notice.

Licence: Apache-2.0, see LICENSE-lightweight-charts.txt.
