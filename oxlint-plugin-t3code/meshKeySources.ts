/**
 * Whether `filename` is production code that handles mesh keys: a shared mesh module or any server source, test support excluded.
 */
export const isMeshKeySource = (filename: string): boolean => {
  const path = filename.replaceAll("\\", "/");
  return (
    /(?:^|\/)(?:packages\/shared\/src\/mesh|apps\/server\/src)\/.*\.ts$/u.test(path) &&
    !/\.(?:test|testkit)\.ts$|\/(?:testkit|testUtils)\//u.test(path)
  );
};
