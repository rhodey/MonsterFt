if (process.argv[3] === 'exit') {
  process.exit(Number(process.argv[4] ?? 0))
}
setInterval(() => {}, 60_000)
