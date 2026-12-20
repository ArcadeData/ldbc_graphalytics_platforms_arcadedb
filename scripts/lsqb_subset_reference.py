#!/usr/bin/env python3
"""Independent reference counts of the nine LSQB queries on a SUBSET of the SNB data, computed from the CSV files in plain Python.

Why: a MATCH formulation can be wrong without any error (OrientDB 3.2.59 returned 1 instead of 504 for Q2, 0 instead of 6198 for
Q3 on this subset). The official SF1 counts catch that too, but only after a 15 minute load; on a small subset the check takes a
minute. Use it whenever a query of the OrientDB-family runner (orient/OrientFamilyLsqb.java) is changed or a new engine is added:

    python3 scripts/lsqb_subset_reference.py --max-rows 20000          # prints the nine reference counts
    # the Java runner loads the same subset with -Dmax.rows=20000 (first N accepted rows per CSV, edges between loaded
    # vertices only), and every query must print exactly these counts

The subset rule mirrors the loader: the first N rows of every vertex CSV; per edge CSV the first N rows whose two ends are loaded.
Semantics are the LSQB ones (homomorphic matching, undirected KNOWS counted once per stored edge and direction, Q7 with
OPTIONAL MATCH, Q8/Q9 anti-patterns).
"""

import argparse
import collections
import csv
import os

DEFAULT_DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "datasets", "social-network-sf1-merged-fk")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", default=DEFAULT_DATA, help="LSQB merged-fk directory")
    ap.add_argument("--max-rows", type=int, default=20000)
    args = ap.parse_args()
    counts = reference_counts(args.data, args.max_rows)
    for q in sorted(counts):
        print(f"{q.upper()} {counts[q]}")


def reference_counts(data_dir, max_rows):
    def rows(name):
        with open(os.path.join(data_dir, name)) as fh:
            yield from csv.DictReader(fh, delimiter="|")

    vertices = {}
    for t in ["Country", "City", "TagClass", "Tag", "Person", "Forum", "Post", "Comment"]:
        vertices[t] = set()
        for i, r in enumerate(rows(t + ".csv")):
            if i >= max_rows:
                break
            vertices[t].add(int(r["id"]))

    def edges(name, from_col, to_col, from_type, to_type):
        out = []
        for r in rows(name):
            if len(out) >= max_rows:
                break
            a, b = r[from_col], r[to_col]
            if a == "" or b == "":
                continue
            a, b = int(a), int(b)
            if a in vertices[from_type] and b in vertices[to_type]:
                out.append((a, b))
        return out

    knows = edges("Person_knows_Person.csv", "person1id", "person2id", "Person", "Person")
    c_creator = edges("Comment.csv", "id", "hascreator_person", "Comment", "Person")
    p_creator = edges("Post.csv", "id", "hascreator_person", "Post", "Person")
    reply_post = edges("Comment.csv", "id", "replyof_post", "Comment", "Post")
    reply_comment = edges("Comment.csv", "id", "replyof_comment", "Comment", "Comment")
    is_part = edges("City.csv", "id", "ispartof_country", "City", "Country")
    located = edges("Person.csv", "id", "islocatedin_city", "Person", "City")
    has_member = edges("Forum_hasMember_Person.csv", "id", "hasmember_person", "Forum", "Person")
    container = edges("Post.csv", "forum_containerof", "id", "Forum", "Post")
    c_tag = edges("Comment_hasTag_Tag.csv", "id", "hastag_tag", "Comment", "Tag")
    p_tag = edges("Post_hasTag_Tag.csv", "id", "hastag_tag", "Post", "Tag")
    tag_type = edges("Tag.csv", "id", "hastype_tagclass", "Tag", "TagClass")
    likes_c = edges("Person_likes_Comment.csv", "id", "likes_comment", "Person", "Comment")
    likes_p = edges("Person_likes_Post.csv", "id", "likes_post", "Person", "Post")
    interest = edges("Person_hasInterest_Tag.csv", "id", "hasinterest_tag", "Person", "Tag")

    def group(pairs, inverse=False):
        g = collections.defaultdict(list)
        for a, b in pairs:
            if inverse:
                g[b].append(a)
            else:
                g[a].append(b)
        return g

    adj = collections.defaultdict(list)          # undirected: one entry per stored edge and direction
    for a, b in knows:
        adj[a].append(b)
        adj[b].append(a)
    pair_count = collections.Counter()
    for a, b in knows:
        pair_count[(a, b)] += 1
        pair_count[(b, a)] += 1
    city_of, country_of = dict(located), dict(is_part)
    comment_creator, post_creator = dict(c_creator), dict(p_creator)
    tagclass, members = group(tag_type), group(has_member)
    forum_of_post = group(container, inverse=True)
    ctags, ptags = group(c_tag), group(p_tag)
    tags_of = collections.defaultdict(list)
    for d in (ctags, ptags):
        for k, v in d.items():
            tags_of[k] += v
    creators = collections.defaultdict(list)
    for a, b in c_creator + p_creator:
        creators[a].append(b)
    replies_to = collections.defaultdict(list)    # message -> comments that reply to it
    for c, m in reply_post + reply_comment:
        replies_to[m].append(c)
    likers = collections.defaultdict(list)
    for a, m in likes_c + likes_p:
        likers[m].append(a)
    interests = collections.Counter(a for a, _ in interest)

    q = {}
    # Q1: country <- city <- person <- forum -> post <- comment -> tag -> tagclass
    total = 0
    for cm, po in reply_post:
        n_tags = sum(1 for t in ctags[cm] if tagclass[t])
        if not n_tags:
            continue
        sub = 0
        for f in forum_of_post[po]:
            for p in members[f]:
                c = city_of.get(p)
                if c is not None and country_of.get(c) is not None:
                    sub += 1
        total += n_tags * sub
    q["q1"] = total
    # Q2: p1 KNOWS p2, comment of p1 replies to a post of p2
    total = 0
    for c, po in reply_post:
        p1, p2 = comment_creator.get(c), post_creator.get(po)
        if p1 is not None and p2 is not None:
            total += pair_count[(p1, p2)]
    q["q2"] = total
    # Q3: triangles of friends living in one country (ordered triples)

    def country(p):
        c = city_of.get(p)
        return country_of.get(c) if c is not None else None

    total = 0
    for p1 in adj:
        for p2 in adj[p1]:
            for p3 in adj[p2]:
                for x in adj[p3]:
                    if x == p1:
                        k = country(p1)
                        if k is not None and k == country(p2) == country(p3):
                            total += 1
    q["q3"] = total
    # Q4 and Q7: per tagged message with a creator
    q4 = q7 = 0
    for m in tags_of:
        n_tags, n_creators = len(tags_of[m]), len(creators[m])
        if not n_tags or not n_creators:
            continue
        n_likes, n_replies = len(likers[m]), len(replies_to[m])
        q4 += n_tags * n_creators * n_likes * n_replies
        q7 += n_tags * n_creators * max(1, n_likes) * max(1, n_replies)
    q["q4"], q["q7"] = q4, q7
    # Q5 and Q8
    q5 = q8 = 0
    for m, cs in replies_to.items():
        for c in cs:
            for t1 in tags_of[m]:
                for t2 in ctags[c]:
                    if t1 != t2:
                        q5 += 1
                        if t1 not in ctags[c]:
                            q8 += 1
    q["q5"], q["q8"] = q5, q8
    # Q6 and Q9
    q6 = q9 = 0
    for p2 in adj:
        for p1 in adj[p2]:
            for p3 in adj[p2]:
                if p1 == p3:
                    continue
                n = interests[p3]
                q6 += n
                if not pair_count[(p1, p3)]:
                    q9 += n
    q["q6"], q["q9"] = q6, q9
    return q


if __name__ == "__main__":
    main()
