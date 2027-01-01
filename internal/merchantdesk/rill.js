// Adapted from Rill (Apache-2.0, see licences/rill.txt):
// https://github.com/rilldata/rill/blob/8e8751bd73d945f36e0aae5d77a39f7359706eac/web-common/src/features/dashboards/leaderboard/leaderboard-utils.ts
// Ported to JS. Use daily facts instead of API suffixes, derive deltas here,
// omit unused URI and total fields, avoid division by zero and empty maxima.
function cleanUpComparisonValue(v, previous, measureNames, selectedIndex) {
  const row = {dimensionValue:v.date, values:{}, prevValues:{}, deltaRels:{}, deltaAbs:{}, selectedIndex};
  for (const name of measureNames) {
    const value = Number.isFinite(v[name]) ? v[name] : null;
    const prev = Number.isFinite(previous?.[name]) ? previous[name] : null;
    row.values[name] = value;
    row.prevValues[name] = prev;
    const delta = value !== null && prev !== null ? value - prev : null;
    row.deltaAbs[name] = Number.isSafeInteger(delta) ? delta : null;
    row.deltaRels[name] = prev > 0 && row.deltaAbs[name] !== null ? delta / prev : null;
  }
  return row;
}
function getLeaderboardMaxValues(allData, measures) {
  return Object.fromEntries(measures.map(name => {
    const numericValues = allData.map(item => {
      const value = item.values[name];
      return Number.isFinite(value) ? Math.abs(value) : null;
    }).filter(Boolean);
    return [name, Math.max(0, ...numericValues)];
  }));
}
