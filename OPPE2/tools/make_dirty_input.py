"""Create a test copy of the dataset with missing hours, duplicates, corrupt rows and shuffled order."""
import csv, random, sys
src, dst = sys.argv[1], sys.argv[2]
random.seed(42)
with open(src, newline="", encoding="utf-8") as f:
    r = csv.reader(f); header = next(r); rows = list(r)
ci, ti = header.index("city"), header.index("timestamp")
first = {}
for i, row in enumerate(rows):
    if row[ci] not in first or row[ti] < rows[first[row[ci]]][ti]:
        first[row[ci]] = i
protected = set(first.values())
removable = [i for i in range(len(rows)) if i not in protected]
removed = set(random.sample(removable, 300))                     # 300 missing hours
kept = [row for i, row in enumerate(rows) if i not in removed]
dups = [list(row) for row in random.sample(kept, 100)]           # 100 duplicate records
bad = []
for k in range(40):                                              # 40 corrupt rows
    row = list(random.choice(kept)); kind = k % 5
    if kind == 0: row[ti] = "not-a-timestamp"
    elif kind == 1: row[ci] = "   "
    elif kind == 2: row[header.index("aqi")] = "N/A"
    elif kind == 3: row[header.index("pm25")] = "-999"
    else: row = row[:5]                                          # truncated row
    bad.append(row)
out = kept + dups + bad
random.shuffle(out)                                              # unsorted input
with open(dst, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f); w.writerow(header); w.writerows(out)
print(f"rows={len(out)} removed_hours=300 duplicates=100 corrupt=40 shuffled=yes -> {dst}")
