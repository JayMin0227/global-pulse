import { readFileSync, writeFileSync } from "node:fs";
import { geoArea, geoEqualEarth, geoGraticule10, geoPath } from "d3-geo";

const [unitsPath, countriesPath] = process.argv.slice(2);
if (!unitsPath || !countriesPath) {
  throw new Error("Pass the Natural Earth 50m map units and countries GeoJSON files.");
}
const readFeatures = (path) => JSON.parse(readFileSync(path, "utf8")).features;
const units = readFeatures(unitsPath);
const countries = readFeatures(countriesPath);
const isoCode = (code) => /^[A-Z]{2}$/.test(code) && code !== "XK";
const projection = geoEqualEarth().fitExtent([[22, 20], [978, 506]], { type: "Sphere" });
const path = geoPath(projection).digits(1);

function orient(geometry) {
  const polygons = geometry.type === "Polygon" ? [geometry.coordinates] : geometry.coordinates;
  return {
    type: "MultiPolygon",
    coordinates: polygons.map((rings) =>
      geoArea({ type: "Polygon", coordinates: rings }) > 2 * Math.PI
        ? rings.map((ring) => [...ring].reverse())
        : rings,
    ),
  };
}

const shapes = units.map(({ properties, geometry }) => ({
  code: isoCode(properties.ISO_A2_EH) ? properties.ISO_A2_EH : null,
  path: path(orient(geometry)),
}));

// ISO territories omitted from the 50m map units. Approximate marker coordinates.
for (const [code, location] of [
  ["BV", [3.4, -54.4]],
  ["GI", [-5.35, 36.14]],
  ["UM", [-177.37, 28.21]], // Midway Atoll
]) {
  shapes.push({ code, point: projection(location).map((value) => +value.toFixed(1)) });
}

const candidates = new Map();
for (const { properties: { FIPS_10: fips, ISO_A2_EH: iso } } of [...countries, ...units]) {
  if (!/^[A-Z]{2}$/.test(fips) || !isoCode(iso)) continue;
  if (!candidates.has(fips)) candidates.set(fips, new Set());
  candidates.get(fips).add(iso);
}
const fipsToIso = Object.fromEntries([...candidates]
  .filter(([, codes]) => codes.size === 1)
  .map(([fips, codes]) => [fips, [...codes][0]]));

// FIPS 10-4 entries absent from the Natural Earth 50m attributes.
Object.assign(fipsToIso, { BV: "BV", GI: "GI", IS: "IL", NO: "NO", OD: "SS" });
const sortedEntries = (object) => Object.fromEntries(Object.entries(object).sort());
const geography = {
  width: 1000,
  height: 526,
  outline: path({ type: "Sphere" }),
  graticule: path(geoGraticule10()),
  coveredCodes: [...new Set(Object.values(fipsToIso))].sort(),
  shapes,
};
const root = new URL("../../", import.meta.url);
writeFileSync(new URL("pipeline/country-codes.json", root), JSON.stringify(sortedEntries(fipsToIso), null, 2) + "\n");
writeFileSync(new URL("web/map.json", root), JSON.stringify(geography) + "\n");
