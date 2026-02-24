"""
DATA 603 - Assignment 2: MapReduce
Author: shashank dev
Date of Birth: January 4, 1998

Book Selected: Harry Potter and the Sorcerer's Stone (Book 1)
  - Birth month = 1  → Book 1 (Sorcerer's Stone)
  - Birth date  = 4  → file1.txt = pages 4-13 of Book 1
  - Birth year (last 2 digits) = 98 → file2.txt = pages 98-107 of Book 1
"""

from functools import reduce
import re
from collections import defaultdict

# ─────────────────────────────────────────────────────────────
# MapReduce helper functions
# ─────────────────────────────────────────────────────────────

def map_words(text):
    """MAP phase: tokenise text, emit (word, 1) for each token."""
    tokens = re.findall(r"[a-zA-Z]+", text.lower())
    return [(token, 1) for token in tokens if len(token) > 1]

def shuffle_and_sort(mapped_pairs):
    """SHUFFLE & SORT phase: group values by key."""
    grouped = defaultdict(list)
    for word, count in mapped_pairs:
        grouped[word].append(count)
    return dict(grouped)

def reduce_counts(grouped):
    """REDUCE phase: sum all counts per key."""
    return {word: reduce(lambda a, b: a + b, counts)
            for word, counts in grouped.items()}

def mapreduce_pipeline(filepath):
    """Run the full MapReduce pipeline on a text file."""
    with open(filepath, 'r') as f:
        text = f.read()
    mapped  = map_words(text)
    grouped = shuffle_and_sort(mapped)
    reduced = reduce_counts(grouped)
    return dict(sorted(reduced.items(), key=lambda x: -x[1]))


# ─────────────────────────────────────────────────────────────
# English vocabulary set used to identify non-English words
# ─────────────────────────────────────────────────────────────

ENGLISH_WORDS = set("""
a about above across after again against age ago all almost along already also
although always am among an and another any anything are aren around as at away
back be because been before being below between both but by called came can cannot
come could day did didn do does doing done down during each else even ever every
everyone everything few first for found from get go going good got great had has
have he her here him his how however if in into is it its just keep know large last
later let life like little long look made make many me might more most move much
must my near never new next no not nothing now of off often on once one only or our
out over own part people perhaps place put quite rather really right said same
saw say see seem she should small so some something sometimes still such take than
that the their them then there these they thing think this those though through time
to told too took toward two under until up us use used very was way we well went
were what when where which while who why will with without would year yes yet you
your yourself able actually add ah ahead air almost always am among an another any
anyone anything area around ask bad bag become began behind believe best better
beyond big bit boy bright bring broken call carry caught certain change children
clear close cold coming corner course cry dark dear different door draw drew each
early else end enough even every exactly eyes face fact fall family far feel felt
find fine floor follow food force forget four friend full gave give given glad
gone green ground grow half hand happen hard haven hear heard heart help high hold
home hope house idea important inside instead kind knew laugh leave left light
live lose love low main matter maybe mean meet mind moment morning mouth near need
nice night nobody none nor number okay old open order others past pay pick point
power pull push reach read ready real reason remember rest road room round sat
save second sent show side simple since sit six sky sleep small soon sort sound
speak start stay step stop street strong suddenly sure talk tell ten thank tonight
town tree try turn usually walk watch water week white whole wide window wish
within wonder write wrong young across air already area arms around ask bear black
body bring broken care carry child class close cold color coming control dark
death dream drive drop else end escape even face fall feel floor follow food
force form found front give glass grade green grow half happen hard head heard
heart help high his hold home hope hour house huge important inside large learn
leave less light like long look love mean middle might moment more mouth move much
need nice night nobody older once open other outside over own path pick place plan
point power reach real rest right rock room round safe save school search second
seem send seven sharp show side simple sit six skin sky sleep slow small soon
sort speak stand start stay step strong suddenly sure thought three tomorrow toward
type upon usually various want wide window wish within wonder word world write
wrong ah er um oh oh's well yes no okay right sure fine glad okay thanks sorry
mr mrs ms dr prof aunt uncle sir lord lady miss madam
""".split())


def find_non_english(word_counts):
    """Return words NOT in the English vocabulary (names, spells, places, etc.)."""
    return {w: c for w, c in word_counts.items() if w not in ENGLISH_WORDS}


# ─────────────────────────────────────────────────────────────
# TASK 1: Word count on file1.txt
# ─────────────────────────────────────────────────────────────

print("=" * 65)
print("TASK 1: Word Count (MapReduce) — file1.txt")
print("        Harry Potter Book 1, Pages 4-13")
print("        (birth date = 4, extract 10 pages starting at page 4)")
print("=" * 65)

wc = mapreduce_pipeline('file1.txt')

print(f"\nTotal unique words : {len(wc)}")
print(f"Total word tokens  : {sum(wc.values())}\n")
print(f"{'Word':<25} {'Count':>6}")
print("-" * 33)
for word, count in wc.items():
    print(f"{word:<25} {count:>6}")


# ─────────────────────────────────────────────────────────────
# TASK 2: Non-English word count on file2.txt
# ─────────────────────────────────────────────────────────────

print("\n" + "=" * 65)
print("TASK 2: Non-English Word Count (MapReduce) — file2.txt")
print("        Harry Potter Book 1, Pages 98-107")
print("        (birth year last 2 digits = 98, extract 10 pages)")
print("=" * 65)
print("Method: words absent from a curated English vocabulary are")
print("flagged as non-English (character names, places, HP spells,")
print("invented terms, etc.).\n")

all_wc   = mapreduce_pipeline('file2.txt')
non_eng  = find_non_english(all_wc)
non_eng  = dict(sorted(non_eng.items(), key=lambda x: -x[1]))

print(f"Total unique words in file2.txt  : {len(all_wc)}")
print(f"Non-English words identified     : {len(non_eng)}\n")
print(f"{'Non-English Word':<25} {'Count':>6}")
print("-" * 33)
for word, count in non_eng.items():
    print(f"{word:<25} {count:>6}")
