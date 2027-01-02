window.BENCHMARK_DATA = {
  "lastUpdate": 1798859697746,
  "repoUrl": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb",
  "entries": {
    "ArcadeDB Mode 1 — Official LDBC Graphalytics": [
      {
        "commit": {
          "author": {
            "name": "robfrank",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "robfrank",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "id": "0493ca2d1cb796dd425d2dfb6e0744a679b142d5",
          "message": "Fix benchmark-history findings: validate bench-data.json, add scripts CI\n\n- Validate mode1/mode2/mode3 bench-data.json is non-empty valid JSON\n  before it becomes the artifact, so an empty/invalid conversion result\n  fails the step instead of silently masquerading as valid data for the\n  publish-benchmarks hashFiles gate to find.\n- Add .github/workflows/scripts-ci.yml to run the .github/scripts unit\n  tests on push/PR, so future edits to the converters are covered by CI.\n- Add a test asserting convert() returns [] for an empty log, covering\n  the empty-result case that motivated the validation fix.\n- Pass step outcomes through env vars instead of interpolating\n  ${{ }} directly into the \"Fail if any mode regressed\" run: block.",
          "timestamp": "2026-08-25T18:40:00Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/0493ca2d1cb796dd425d2dfb6e0744a679b142d5"
        },
        "date": 1787685383901,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.182,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.114,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 95.34,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.02,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 95.34,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.164,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 95.34,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.816,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 95.34,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.129,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 95.34,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.832,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "bf9cf4e9c3dbc534e46064bdafd743be31a02cfb",
          "message": "Add CNAME for bench.arcadedb.com custom domain (#25)\n\nCommitted alongside the landing page so it's version-controlled and\nrepublished automatically every publish-benchmarks run, rather than\nrelying solely on GitHub's UI-managed file. Requires a DNS CNAME record\n(bench -> arcadedata.github.io) and enabling the custom domain in repo\nSettings -> Pages, both outside what this commit can do.\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-25T19:32:52Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/bf9cf4e9c3dbc534e46064bdafd743be31a02cfb"
        },
        "date": 1787686586319,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.037,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.218,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 78.929,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.669,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 78.929,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.422,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 78.929,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.214,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 78.929,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.368,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 78.929,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 31.582,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "robfrank",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "robfrank",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "id": "01f00a2649a1a354ce3ee7cac66571d1905a9552",
          "message": "Merge branch 'main' of github.com:ArcadeData/ldbc_graphalytics_platforms_arcadedb",
          "timestamp": "2026-08-26T13:21:05Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/01f00a2649a1a354ce3ee7cac66571d1905a9552"
        },
        "date": 1787751195916,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 99.834,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.147,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 98.776,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 28.847,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 98.776,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 14.429,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 98.776,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 26.294,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 98.776,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 14.746,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 98.776,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 37.278,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1787838919627,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 75.472,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.607,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 93.017,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.023,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 93.017,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.17,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 93.017,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.321,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 93.017,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.678,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 93.017,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.085,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1787929366919,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 88.313,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.513,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.825,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.096,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.825,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.899,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.825,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 24.69,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.825,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.086,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.825,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.052,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1787997165839,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.349,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.965,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 93.096,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.504,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 93.096,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.518,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 93.096,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 25.199,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 93.096,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.735,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 93.096,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.646,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788080784697,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 99.621,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 37.107,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 117.065,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 27.155,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 117.065,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 13.631,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 117.065,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 30.083,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 117.065,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 14.217,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 117.065,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 36.234,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788168508420,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 73.099,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.494,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 76.546,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.151,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 76.546,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.629,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 76.546,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.219,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 76.546,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.309,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 76.546,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.315,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788251225476,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.592,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.683,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 90.664,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.214,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 90.664,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.269,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 90.664,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.182,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 90.664,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.897,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 90.664,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.004,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788335330924,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 91.763,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.874,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 85.868,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.438,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 85.868,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.804,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 85.868,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.079,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 85.868,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.977,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 85.868,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 34.101,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788422214254,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 89.479,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.948,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 88.777,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.535,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 88.777,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.69,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 88.777,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.703,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 88.777,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.368,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 88.777,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.461,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788508350570,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.295,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.668,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.44,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.965,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.44,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.631,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.44,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 24.25,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.44,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.11,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.44,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 31.834,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788593682477,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.975,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.437,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 85.541,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.093,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 85.541,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 14.32,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 85.541,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.276,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 85.541,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.003,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 85.541,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.317,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788680834433,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 87.938,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.592,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 84.203,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.822,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 84.203,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.269,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 84.203,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.54,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 84.203,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.252,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 84.203,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.314,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788768319621,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 88.31,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.01,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 90.866,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.484,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 90.866,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.681,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 90.866,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.486,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 90.866,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.275,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 90.866,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.671,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a8608d741a96ffcd99fc74089af84ee46f03aa7f",
          "message": "Run the benchmark workflow daily instead of weekly (#26)\n\nCo-authored-by: Claude Sonnet 5 <noreply@anthropic.com>",
          "timestamp": "2026-08-26T14:01:57Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/a8608d741a96ffcd99fc74089af84ee46f03aa7f"
        },
        "date": 1788854418296,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 81.415,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.203,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 98.231,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 22.997,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 98.231,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.637,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 98.231,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 26.599,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 98.231,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.466,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 98.231,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.321,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1788940938230,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 89.97,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.215,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 89.331,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 26.279,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 89.331,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 13.022,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 89.331,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.177,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 89.331,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.897,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 89.331,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.246,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789027284414,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 79.81,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 24.532,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 89.834,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 22.047,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 89.834,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.202,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 89.834,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.011,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 89.834,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.539,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 89.834,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.731,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789113432894,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 83.649,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.264,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 89.645,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.61,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 89.645,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.852,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 89.645,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 24.806,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 89.645,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.863,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 89.645,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.949,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789199452492,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 90.661,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.222,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 88.381,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 26.723,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 88.381,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.88,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 88.381,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.522,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 88.381,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.857,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 88.381,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.408,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789286965475,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 92.815,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.619,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 89.019,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.826,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 89.019,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.601,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 89.019,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 25.655,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 89.019,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.485,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 89.019,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.572,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789375416344,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 94.106,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 25.965,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 95.626,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 26.561,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 95.626,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.269,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 95.626,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.001,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 95.626,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.682,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 95.626,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.549,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789461130249,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 87.826,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.779,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 82.924,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.703,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 82.924,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.583,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 82.924,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 25.905,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 82.924,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.074,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 82.924,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.673,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789547228788,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 77.379,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 30.12,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 124.772,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.297,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 124.772,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.824,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 124.772,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.257,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 124.772,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.044,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 124.772,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.272,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789633953832,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.682,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.759,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.063,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.156,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.063,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.715,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.063,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.523,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.063,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 18.532,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.063,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.233,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789718859188,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 89.821,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.51,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 90.493,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.646,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 90.493,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.791,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 90.493,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.755,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 90.493,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.552,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 90.493,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.047,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789804619785,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 76.326,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 27.959,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 76.55,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.488,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 76.55,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.397,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 76.55,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 24.041,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 76.55,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.566,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 76.55,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.573,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789892740708,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 74.353,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.706,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 73.738,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.069,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 73.738,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.219,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 73.738,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 17.822,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 73.738,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.499,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 73.738,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.795,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1789980352173,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 90.208,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.968,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 106.049,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.018,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 106.049,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.068,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 106.049,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.414,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 106.049,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.919,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 106.049,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.838,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790065433317,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.48,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.662,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 88.409,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.703,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 88.409,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.76,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 88.409,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.404,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 88.409,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.805,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 88.409,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.65,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790151954815,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 73.419,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 23.675,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 90.985,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.04,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 90.985,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.954,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 90.985,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.073,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 90.985,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.188,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 90.985,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.667,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790237811599,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 73.551,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.202,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 75.178,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.177,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 75.178,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.985,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 75.178,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.56,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 75.178,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.591,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 75.178,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.787,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790325648170,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 84.804,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.401,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.03,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.83,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.03,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.453,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.03,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.422,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.03,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.619,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.03,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.777,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790411252638,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 84.698,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.989,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 85.136,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.67,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 85.136,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.504,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 85.136,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 25.8,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 85.136,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.551,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 85.136,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.066,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790499814132,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 59.72,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.387,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 70.308,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 17.406,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 70.308,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.452,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 70.308,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.588,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 70.308,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.767,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 70.308,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.727,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790587873617,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 83.408,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.984,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 83.644,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.47,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 83.644,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 15.891,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 83.644,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.605,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 83.644,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.696,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 83.644,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.63,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790674632681,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.249,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.863,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 90.277,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.003,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 90.277,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.818,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 90.277,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.066,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 90.277,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 12.56,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 90.277,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.299,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790760487088,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.204,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.207,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 82.493,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.535,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 82.493,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.659,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 82.493,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.533,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 82.493,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.759,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 82.493,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 31.748,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790848540352,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 88.46,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.877,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 86.902,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.368,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 86.902,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.66,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 86.902,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.061,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 86.902,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.434,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 86.902,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.763,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff",
          "message": "Bump actions/setup-java from 5.7.0 to 6.0.0 (#27)\n\nSigned-off-by: dependabot[bot] <support@github.com>",
          "timestamp": "2026-09-08T08:35:44Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/02e1d824a2ff1bfc1574bbdda7cb9b3c2344bfff"
        },
        "date": 1790933447828,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 78.29,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.333,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.829,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.143,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.829,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.23,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.829,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.934,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.829,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.601,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.829,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.159,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "cdbda3259bee365bd2e9077da9205dfd5b7aebd6",
          "message": "Updated results",
          "timestamp": "2026-10-03T04:37:25Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/cdbda3259bee365bd2e9077da9205dfd5b7aebd6"
        },
        "date": 1791018153647,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 96.904,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 25.576,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 108.488,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.279,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 108.488,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.311,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 108.488,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 31.35,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 108.488,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.527,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 108.488,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.476,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "cdbda3259bee365bd2e9077da9205dfd5b7aebd6",
          "message": "Updated results",
          "timestamp": "2026-10-03T04:37:25Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/cdbda3259bee365bd2e9077da9205dfd5b7aebd6"
        },
        "date": 1791106230561,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 88.251,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.935,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 86.614,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.256,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 86.614,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.76,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 86.614,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.827,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 86.614,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.911,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 86.614,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.677,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "190ea994c16c1d00a3afb9623dd441ca6b78d032",
          "message": "Move the release-over-release history out of the README into ArcadeDB-release-progress.md\n\nThe README keeps the current multi-vendor comparison and links the history. The new file holds the\n26.8.1 to 26.10.1-SNAPSHOT tables unchanged plus the later merged fixes (WCC union-find #9133,\nrestored-view wait #9220/#9221) measured on AC power.",
          "timestamp": "2026-10-04T20:03:55Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/190ea994c16c1d00a3afb9623dd441ca6b78d032"
        },
        "date": 1791194984310,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 84.763,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.676,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 90.153,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.358,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 90.153,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.684,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 90.153,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.157,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 90.153,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 13.638,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 90.153,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.779,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Roberto Franchini",
            "username": "robfrank",
            "email": "ro.franchini@gmail.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "959d0e7758554be571e904d1b11240fbf8a83851",
          "message": "add maven central snapshot repo (#34)",
          "timestamp": "2026-10-14T08:22:28Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/959d0e7758554be571e904d1b11240fbf8a83851"
        },
        "date": 1791966580784,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 56.596,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 12.936,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 52.051,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 11.692,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 52.051,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 6.031,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 52.051,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.313,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 52.051,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.591,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 52.051,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 20.93,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f262f36cd5211def3974ffd9e392b4ce388c31be",
          "message": "Bump actions/setup-java from 6.0.0 to 6.0.1 (#31) [skip ci]\n\nBumps [actions/setup-java](https://github.com/actions/setup-java) from 6.0.0 to 6.0.1.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/actions/setup-java/releases\">actions/setup-java's releases</a>.</em></p>\n<blockquote>\n<h2>v6.0.1</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>Fix failing GitHub Actions job for temurin 17 by <a href=\"https://github.com/brunoborges\"><code>@​brunoborges</code></a> with <a href=\"https://github.com/Copilot\"><code>@​Copilot</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1259\">actions/setup-java#1259</a></li>\n<li>Fix Temurin EA E2E signature verification by <a href=\"https://github.com/brunoborges\"><code>@​brunoborges</code></a> with <a href=\"https://github.com/Copilot\"><code>@​Copilot</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1260\">actions/setup-java#1260</a></li>\n<li>Fix Alpine GPG verification failures and support multiple keys by <a href=\"https://github.com/brunoborges\"><code>@​brunoborges</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1262\">actions/setup-java#1262</a></li>\n<li>Fix import-safe checks when scripts are run from a path with symlinks by <a href=\"https://github.com/otaconix\"><code>@​otaconix</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1265\">actions/setup-java#1265</a></li>\n<li>Avoid macOS GPG socket overflow on long runner paths by <a href=\"https://github.com/brunoborges\"><code>@​brunoborges</code></a> with <a href=\"https://github.com/Copilot\"><code>@​Copilot</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1266\">actions/setup-java#1266</a></li>\n<li>Complete v6 release highlights in README by <a href=\"https://github.com/brunoborges\"><code>@​brunoborges</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1254\">actions/setup-java#1254</a></li>\n<li>Group and slow routine Dependabot updates by <a href=\"https://github.com/brunoborges\"><code>@​brunoborges</code></a> in <a href=\"https://redirect.github.com/actions/setup-java/pull/1255\">actions/setup-java#1255</a></li>\n<li>chore(deps-dev): update eslint and globals by <a href=\"https://github.com/dependabot\"><code>@​dependabot</code></a>[bot] in <a href=\"https://redirect.github.com/actions/setup-java/pull/1256\">actions/setup-java#1256</a></li>\n</ul>\n<h2>New Contributors</h2>\n<ul>\n<li><a href=\"https://github.com/otaconix\"><code>@​otaconix</code></a> made their first contribution in <a href=\"https://redirect.github.com/actions/setup-java/pull/1265\">actions/setup-java#1265</a></li>\n</ul>\n<p><strong>Full Changelog</strong>: <a href=\"https://github.com/actions/setup-java/compare/v6.0.0...v6.0.1\">https://github.com/actions/setup-java/compare/v6.0.0...v6.0.1</a></p>\n</blockquote>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/actions/setup-java/commit/de7274f081f381c8f8158605e0321c36c376e2e6\"><code>de7274f</code></a> Avoid macOS GPG socket overflow on long runner paths (<a href=\"https://redirect.github.com/actions/setup-java/issues/1266\">#1266</a>)</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/134912a529122c8803d42fbefc4adb2bd177f986\"><code>134912a</code></a> Fix import-safe checks when scripts are run from a path with symlinks (<a href=\"https://redirect.github.com/actions/setup-java/issues/1265\">#1265</a>)</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/0781fc6af30d3e1f67f2d243034e1a15cf5f3677\"><code>0781fc6</code></a> Fix alpine failures by switching default back to only warn on verification fa...</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/4889c4aff54cecfc8d479c505d9893fd814df73f\"><code>4889c4a</code></a> Fix Temurin EA E2E signature verification (<a href=\"https://redirect.github.com/actions/setup-java/issues/1260\">#1260</a>)</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/8fd32400856216412ac77ad6dc67cca66ecffb93\"><code>8fd3240</code></a> [WIP] Fix failing GitHub Actions job for temurin 17 (<a href=\"https://redirect.github.com/actions/setup-java/issues/1259\">#1259</a>)</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/273229181560643261a71a1544c22304f2a40df8\"><code>2732291</code></a> chore(deps-dev): update eslint and globals (<a href=\"https://redirect.github.com/actions/setup-java/issues/1256\">#1256</a>)</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/1a8f22b7f7b115efae2d0dbe944753d561a53801\"><code>1a8f22b</code></a> chore: streamline Dependabot updates (<a href=\"https://redirect.github.com/actions/setup-java/issues/1255\">#1255</a>)</li>\n<li><a href=\"https://github.com/actions/setup-java/commit/85030b78b58b52f56c1ed3d0e893d2c93117274b\"><code>85030b7</code></a> docs: complete v6 release highlights (<a href=\"https://redirect.github.com/actions/setup-java/issues/1254\">#1254</a>)</li>\n<li>See full diff in <a href=\"https://github.com/actions/setup-java/compare/dd06d9cba3e5552c54d9f8ea23572deb30010f7c...de7274f081f381c8f8158605e0321c36c376e2e6\">compare view</a></li>\n</ul>\n</details>\n<br />",
          "timestamp": "2026-10-14T08:37:48Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/f262f36cd5211def3974ffd9e392b4ce388c31be"
        },
        "date": 1792051710220,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 87.567,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.834,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 70.318,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 17.293,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 70.318,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.989,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 70.318,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.799,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 70.318,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.841,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 70.318,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.427,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792137676381,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 75.516,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 13.819,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 62.599,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 14.257,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 62.599,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 7.78,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 62.599,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 17.067,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 62.599,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.634,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 62.599,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.093,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792222690533,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 62.611,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 12.309,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 58.852,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 13.289,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 58.852,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 6.678,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 58.852,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.011,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 58.852,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.317,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 58.852,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.511,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792310086534,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 84.213,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.104,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 72.045,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.668,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 72.045,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.587,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 72.045,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.905,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 72.045,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.614,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 72.045,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.922,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792399133135,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 105.082,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.672,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.155,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.295,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.155,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.4,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.155,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.65,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.155,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.185,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.155,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.649,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792484435007,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 97.722,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.783,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 76.794,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.424,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 76.794,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.268,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 76.794,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 26.282,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 76.794,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.908,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 76.794,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.291,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792571192013,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 96.093,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.663,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 80.067,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.136,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 80.067,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.848,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 80.067,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 28.154,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 80.067,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.771,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 80.067,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 34.85,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792657527531,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 65.865,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.262,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 53.562,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 12.55,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 53.562,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 6.494,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 53.562,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.209,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 53.562,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.769,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 53.562,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.368,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "abc5b55ef7c4cbf170d6e78e077f423749692f1e",
          "message": "Using ArcadeDB 26.10.2",
          "timestamp": "2026-10-15T21:31:09Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/abc5b55ef7c4cbf170d6e78e077f423749692f1e"
        },
        "date": 1792743793416,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 71.979,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 13.694,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 69.927,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 13.773,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 69.927,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 7.164,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 69.927,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.888,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 69.927,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.639,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 69.927,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.364,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "05691af13638f6dedd20a63f17616434448e4500",
          "message": "Bump actions/upload-artifact from 7.0.1 to 7.0.2 (#36) [skip ci]\n\nBumps [actions/upload-artifact](https://github.com/actions/upload-artifact) from 7.0.1 to 7.0.2.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/actions/upload-artifact/releases\">actions/upload-artifact's releases</a>.</em></p>\n<blockquote>\n<h2>v7.0.2</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>Improves artifact download retries when the service returns HTTP 429 (rate limiting), including honoring valid Retry-After headers.</li>\n<li>Updates <code>@​actions/artifact</code> to v6.3.1.</li>\n</ul>\n<h2>New Contributors</h2>\n<ul>\n<li><a href=\"https://github.com/tunc-d\"><code>@​tunc-d</code></a> made their first contribution in <a href=\"https://redirect.github.com/actions/upload-artifact/pull/821\">actions/upload-artifact#821</a></li>\n</ul>\n<p><strong>Full Changelog</strong>: <a href=\"https://github.com/actions/upload-artifact/compare/v7.0.1...v7.0.2\">https://github.com/actions/upload-artifact/compare/v7.0.1...v7.0.2</a></p>\n</blockquote>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/cf430e030ddbb5b0abf93d22962f4752f3646cd9\"><code>cf430e0</code></a> Merge pull request <a href=\"https://redirect.github.com/actions/upload-artifact/issues/822\">#822</a> from actions/tunc-d-prepare-upload-v7-0-2</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/c2acdedd35a8824a1552c7137f8c18288c3ea469\"><code>c2acded</code></a> chore: prepare v7.0.2 release</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/4687c1bbaa0a58abb517d90b4bbade6754c80c1a\"><code>4687c1b</code></a> Merge pull request <a href=\"https://redirect.github.com/actions/upload-artifact/issues/821\">#821</a> from actions/tunc-d-upload-artifact-package-bump</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/8cbe1bebdb858105d8fdd88f81404d4de4595719\"><code>8cbe1be</code></a> Bump <code>@​actions/artifact</code> to 6.3.1</li>\n<li>See full diff in <a href=\"https://github.com/actions/upload-artifact/compare/043fb46d1a93c77aae656e7c1c64a875d1fc6a0a...cf430e030ddbb5b0abf93d22962f4752f3646cd9\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=actions/upload-artifact&package-manager=github_actions&previous-version=7.0.1&new-version=7.0.2)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-10-23T14:23:27Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/05691af13638f6dedd20a63f17616434448e4500"
        },
        "date": 1792828958214,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 94.232,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.793,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 71.812,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 17.42,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 71.812,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.726,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 71.812,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.33,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 71.812,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.978,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 71.812,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 34.111,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "05691af13638f6dedd20a63f17616434448e4500",
          "message": "Bump actions/upload-artifact from 7.0.1 to 7.0.2 (#36) [skip ci]\n\nBumps [actions/upload-artifact](https://github.com/actions/upload-artifact) from 7.0.1 to 7.0.2.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/actions/upload-artifact/releases\">actions/upload-artifact's releases</a>.</em></p>\n<blockquote>\n<h2>v7.0.2</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>Improves artifact download retries when the service returns HTTP 429 (rate limiting), including honoring valid Retry-After headers.</li>\n<li>Updates <code>@​actions/artifact</code> to v6.3.1.</li>\n</ul>\n<h2>New Contributors</h2>\n<ul>\n<li><a href=\"https://github.com/tunc-d\"><code>@​tunc-d</code></a> made their first contribution in <a href=\"https://redirect.github.com/actions/upload-artifact/pull/821\">actions/upload-artifact#821</a></li>\n</ul>\n<p><strong>Full Changelog</strong>: <a href=\"https://github.com/actions/upload-artifact/compare/v7.0.1...v7.0.2\">https://github.com/actions/upload-artifact/compare/v7.0.1...v7.0.2</a></p>\n</blockquote>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/cf430e030ddbb5b0abf93d22962f4752f3646cd9\"><code>cf430e0</code></a> Merge pull request <a href=\"https://redirect.github.com/actions/upload-artifact/issues/822\">#822</a> from actions/tunc-d-prepare-upload-v7-0-2</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/c2acdedd35a8824a1552c7137f8c18288c3ea469\"><code>c2acded</code></a> chore: prepare v7.0.2 release</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/4687c1bbaa0a58abb517d90b4bbade6754c80c1a\"><code>4687c1b</code></a> Merge pull request <a href=\"https://redirect.github.com/actions/upload-artifact/issues/821\">#821</a> from actions/tunc-d-upload-artifact-package-bump</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/8cbe1bebdb858105d8fdd88f81404d4de4595719\"><code>8cbe1be</code></a> Bump <code>@​actions/artifact</code> to 6.3.1</li>\n<li>See full diff in <a href=\"https://github.com/actions/upload-artifact/compare/043fb46d1a93c77aae656e7c1c64a875d1fc6a0a...cf430e030ddbb5b0abf93d22962f4752f3646cd9\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=actions/upload-artifact&package-manager=github_actions&previous-version=7.0.1&new-version=7.0.2)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-10-23T14:23:27Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/05691af13638f6dedd20a63f17616434448e4500"
        },
        "date": 1792916128622,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 90.667,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.185,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 71.617,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.844,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 71.617,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.548,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 71.617,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 25.088,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 71.617,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.485,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 71.617,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.622,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "05691af13638f6dedd20a63f17616434448e4500",
          "message": "Bump actions/upload-artifact from 7.0.1 to 7.0.2 (#36) [skip ci]\n\nBumps [actions/upload-artifact](https://github.com/actions/upload-artifact) from 7.0.1 to 7.0.2.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/actions/upload-artifact/releases\">actions/upload-artifact's releases</a>.</em></p>\n<blockquote>\n<h2>v7.0.2</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>Improves artifact download retries when the service returns HTTP 429 (rate limiting), including honoring valid Retry-After headers.</li>\n<li>Updates <code>@​actions/artifact</code> to v6.3.1.</li>\n</ul>\n<h2>New Contributors</h2>\n<ul>\n<li><a href=\"https://github.com/tunc-d\"><code>@​tunc-d</code></a> made their first contribution in <a href=\"https://redirect.github.com/actions/upload-artifact/pull/821\">actions/upload-artifact#821</a></li>\n</ul>\n<p><strong>Full Changelog</strong>: <a href=\"https://github.com/actions/upload-artifact/compare/v7.0.1...v7.0.2\">https://github.com/actions/upload-artifact/compare/v7.0.1...v7.0.2</a></p>\n</blockquote>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/cf430e030ddbb5b0abf93d22962f4752f3646cd9\"><code>cf430e0</code></a> Merge pull request <a href=\"https://redirect.github.com/actions/upload-artifact/issues/822\">#822</a> from actions/tunc-d-prepare-upload-v7-0-2</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/c2acdedd35a8824a1552c7137f8c18288c3ea469\"><code>c2acded</code></a> chore: prepare v7.0.2 release</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/4687c1bbaa0a58abb517d90b4bbade6754c80c1a\"><code>4687c1b</code></a> Merge pull request <a href=\"https://redirect.github.com/actions/upload-artifact/issues/821\">#821</a> from actions/tunc-d-upload-artifact-package-bump</li>\n<li><a href=\"https://github.com/actions/upload-artifact/commit/8cbe1bebdb858105d8fdd88f81404d4de4595719\"><code>8cbe1be</code></a> Bump <code>@​actions/artifact</code> to 6.3.1</li>\n<li>See full diff in <a href=\"https://github.com/actions/upload-artifact/compare/043fb46d1a93c77aae656e7c1c64a875d1fc6a0a...cf430e030ddbb5b0abf93d22962f4752f3646cd9\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=actions/upload-artifact&package-manager=github_actions&previous-version=7.0.1&new-version=7.0.2)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-10-23T14:23:27Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/05691af13638f6dedd20a63f17616434448e4500"
        },
        "date": 1792984959016,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 67.781,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 11.867,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 52.792,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 12.664,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 52.792,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 6.81,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 52.792,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.192,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 52.792,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.119,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 52.792,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.703,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "9ef40c966b8c02daa691bc0a4bc1afc37c0cd3c4",
          "message": "Bump actions/setup-java from 6.0.1 to 6.1.0 (#37)\n\nBumps [actions/setup-java](https://github.com/actions/setup-java) from 6.0.1 to 6.1.0.\n- [Release notes](https://github.com/actions/setup-java/releases)\n- [Commits](https://github.com/actions/setup-java/compare/de7274f081f381c8f8158605e0321c36c376e2e6...b843ebf9b913146b38da2eaa7aeddf76074ae1ad)\n\n---\nupdated-dependencies:\n- dependency-name: actions/setup-java\n  dependency-version: 6.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-10-26T17:50:24Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/9ef40c966b8c02daa691bc0a4bc1afc37c0cd3c4"
        },
        "date": 1793071340498,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 91.855,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.911,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 70.922,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.618,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 70.922,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.73,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 70.922,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 24.357,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 70.922,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.948,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 70.922,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.537,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "9ef40c966b8c02daa691bc0a4bc1afc37c0cd3c4",
          "message": "Bump actions/setup-java from 6.0.1 to 6.1.0 (#37)\n\nBumps [actions/setup-java](https://github.com/actions/setup-java) from 6.0.1 to 6.1.0.\n- [Release notes](https://github.com/actions/setup-java/releases)\n- [Commits](https://github.com/actions/setup-java/compare/de7274f081f381c8f8158605e0321c36c376e2e6...b843ebf9b913146b38da2eaa7aeddf76074ae1ad)\n\n---\nupdated-dependencies:\n- dependency-name: actions/setup-java\n  dependency-version: 6.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-10-26T17:50:24Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/9ef40c966b8c02daa691bc0a4bc1afc37c0cd3c4"
        },
        "date": 1793157526933,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 97.752,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.209,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 73.507,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.672,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 73.507,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.785,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 73.507,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.965,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 73.507,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.725,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 73.507,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 32.309,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "9ef40c966b8c02daa691bc0a4bc1afc37c0cd3c4",
          "message": "Bump actions/setup-java from 6.0.1 to 6.1.0 (#37)\n\nBumps [actions/setup-java](https://github.com/actions/setup-java) from 6.0.1 to 6.1.0.\n- [Release notes](https://github.com/actions/setup-java/releases)\n- [Commits](https://github.com/actions/setup-java/compare/de7274f081f381c8f8158605e0321c36c376e2e6...b843ebf9b913146b38da2eaa7aeddf76074ae1ad)\n\n---\nupdated-dependencies:\n- dependency-name: actions/setup-java\n  dependency-version: 6.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-10-26T17:50:24Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/9ef40c966b8c02daa691bc0a4bc1afc37c0cd3c4"
        },
        "date": 1793243855667,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 65.615,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 12.253,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 55.939,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 19.007,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 55.939,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.14,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 55.939,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.713,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 55.939,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.269,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 55.939,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.071,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "c9b52eaecd1943fe90fefe2eaa2b369761f02fab",
          "message": "JVM memory probe: live heap and real footprint of ArcadeDB Docker and Neo4j under the fixed 12 GB heap\n\nBENCH_JVM_PROBE=1 runs jcmd inside the vendor's container before the first timed operation and after the\ntimed runs of each one: GC.class_histogram for the live heap (a full GC on any collector; GC.run is a no-op\non Neo4j, which starts with -XX:+DisableExplicitGC), VM.native_memory summary for the JVM's native memory,\nand docker stats for the container footprint (working set minus the unused part of the fixed heap).\nStored in result[\"_memory\"][\"jvm\"]. ARCADEDB_SERVER_FLAGS passes extra server settings.\n\nFirst results on datagen-7_5-fb (results-jvm-memory-2026-10-29.md): ArcadeDB 2.4-2.5 GiB with the default\npage cache, 1.2-1.25 GiB with maxPageRAM=512 (no change in compute time); Neo4j + GDS 1.9-2.0 GiB.",
          "timestamp": "2026-10-30T01:44:02Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c9b52eaecd1943fe90fefe2eaa2b369761f02fab"
        },
        "date": 1793330318487,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 80.9,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.722,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 73.067,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.23,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 73.067,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.889,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 73.067,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.275,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 73.067,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.46,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 73.067,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.947,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "1ee2053afba59e3938e29a22df73268fb164cf2d",
          "message": "Stream ArcadeDB results as NDJSON; re-measure minimum RAM after ArcadeDB #11013\n\nEvery row-returning call of the ArcadeDB drivers (Graphalytics and LSQB) now reads the result as NDJSON\n(Accept: application/x-ndjson, shared/arcadedb_http.stream_rows): the buffered application/json response\nbuilds the whole result in the server heap (about 1 GB for a 2.4M-row output) and set the minimum heap of\ngraph500-22. The stream fails on a missing stats line, a mid-stream error or a truncated result. PROFILE,\nstatus checks and DDL stay on application/json. Checked: datagen outputs 6/6 valid with the published\ncompute times, LSQB 9/9 counts.\n\nMinimum-memory experiment switches: the driver stops when the view reports FAILED (with buildError);\nARCADEDB_CLEAN_STOP=1 stops the server gracefully so the view is persisted and reused; ARCADEDB_GC replaces\nZGC; BENCH_ALLOW_BATTERY=1 skips the AC wait (result still flagged); min_heap.py --compute-only passes on\nthe summary checks without the full-output export.\n\nResults (results-min-memory-11013-2026-10-30.md, chart docs/images/ram-arcadedb-neo4j-memgraph.svg),\ncontainer RAM for the full validated suite with default settings:\ndatagen-7_5-fb: ArcadeDB 2.24 GiB, Neo4j + GDS 2.59 GiB, Memgraph 25.63 GiB.\ngraph500-22: ArcadeDB 2.80 GiB, Neo4j + GDS 5.21 GiB, Memgraph out of memory at 32 GiB.\nAt rest on datagen: ArcadeDB 0.92 GiB, Neo4j 2.0 GiB. With a 128 MB page cache and a clean restart\nArcadeDB runs graph500-22 in 2.24 GiB; without the edge weights in the view, 1.46 GiB.",
          "timestamp": "2026-10-30T21:50:08Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ee2053afba59e3938e29a22df73268fb164cf2d"
        },
        "date": 1793416625158,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 88.612,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.163,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 71.289,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 24.9,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 71.289,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.041,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 71.289,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.596,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 71.289,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.4,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 71.289,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.836,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "1ee2053afba59e3938e29a22df73268fb164cf2d",
          "message": "Stream ArcadeDB results as NDJSON; re-measure minimum RAM after ArcadeDB #11013\n\nEvery row-returning call of the ArcadeDB drivers (Graphalytics and LSQB) now reads the result as NDJSON\n(Accept: application/x-ndjson, shared/arcadedb_http.stream_rows): the buffered application/json response\nbuilds the whole result in the server heap (about 1 GB for a 2.4M-row output) and set the minimum heap of\ngraph500-22. The stream fails on a missing stats line, a mid-stream error or a truncated result. PROFILE,\nstatus checks and DDL stay on application/json. Checked: datagen outputs 6/6 valid with the published\ncompute times, LSQB 9/9 counts.\n\nMinimum-memory experiment switches: the driver stops when the view reports FAILED (with buildError);\nARCADEDB_CLEAN_STOP=1 stops the server gracefully so the view is persisted and reused; ARCADEDB_GC replaces\nZGC; BENCH_ALLOW_BATTERY=1 skips the AC wait (result still flagged); min_heap.py --compute-only passes on\nthe summary checks without the full-output export.\n\nResults (results-min-memory-11013-2026-10-30.md, chart docs/images/ram-arcadedb-neo4j-memgraph.svg),\ncontainer RAM for the full validated suite with default settings:\ndatagen-7_5-fb: ArcadeDB 2.24 GiB, Neo4j + GDS 2.59 GiB, Memgraph 25.63 GiB.\ngraph500-22: ArcadeDB 2.80 GiB, Neo4j + GDS 5.21 GiB, Memgraph out of memory at 32 GiB.\nAt rest on datagen: ArcadeDB 0.92 GiB, Neo4j 2.0 GiB. With a 128 MB page cache and a clean restart\nArcadeDB runs graph500-22 in 2.24 GiB; without the edge weights in the view, 1.46 GiB.",
          "timestamp": "2026-10-30T21:50:08Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ee2053afba59e3938e29a22df73268fb164cf2d"
        },
        "date": 1793502977787,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 66.828,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 14.911,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 54.822,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 17.903,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 54.822,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.415,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 54.822,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.889,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 54.822,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.707,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 54.822,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.908,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "1ee2053afba59e3938e29a22df73268fb164cf2d",
          "message": "Stream ArcadeDB results as NDJSON; re-measure minimum RAM after ArcadeDB #11013\n\nEvery row-returning call of the ArcadeDB drivers (Graphalytics and LSQB) now reads the result as NDJSON\n(Accept: application/x-ndjson, shared/arcadedb_http.stream_rows): the buffered application/json response\nbuilds the whole result in the server heap (about 1 GB for a 2.4M-row output) and set the minimum heap of\ngraph500-22. The stream fails on a missing stats line, a mid-stream error or a truncated result. PROFILE,\nstatus checks and DDL stay on application/json. Checked: datagen outputs 6/6 valid with the published\ncompute times, LSQB 9/9 counts.\n\nMinimum-memory experiment switches: the driver stops when the view reports FAILED (with buildError);\nARCADEDB_CLEAN_STOP=1 stops the server gracefully so the view is persisted and reused; ARCADEDB_GC replaces\nZGC; BENCH_ALLOW_BATTERY=1 skips the AC wait (result still flagged); min_heap.py --compute-only passes on\nthe summary checks without the full-output export.\n\nResults (results-min-memory-11013-2026-10-30.md, chart docs/images/ram-arcadedb-neo4j-memgraph.svg),\ncontainer RAM for the full validated suite with default settings:\ndatagen-7_5-fb: ArcadeDB 2.24 GiB, Neo4j + GDS 2.59 GiB, Memgraph 25.63 GiB.\ngraph500-22: ArcadeDB 2.80 GiB, Neo4j + GDS 5.21 GiB, Memgraph out of memory at 32 GiB.\nAt rest on datagen: ArcadeDB 0.92 GiB, Neo4j 2.0 GiB. With a 128 MB page cache and a clean restart\nArcadeDB runs graph500-22 in 2.24 GiB; without the edge weights in the view, 1.46 GiB.",
          "timestamp": "2026-10-30T21:50:08Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ee2053afba59e3938e29a22df73268fb164cf2d"
        },
        "date": 1793589564651,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 99.658,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.846,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 87.119,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.297,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 87.119,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.18,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 87.119,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.409,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 87.119,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.919,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 87.119,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.931,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "1ee2053afba59e3938e29a22df73268fb164cf2d",
          "message": "Stream ArcadeDB results as NDJSON; re-measure minimum RAM after ArcadeDB #11013\n\nEvery row-returning call of the ArcadeDB drivers (Graphalytics and LSQB) now reads the result as NDJSON\n(Accept: application/x-ndjson, shared/arcadedb_http.stream_rows): the buffered application/json response\nbuilds the whole result in the server heap (about 1 GB for a 2.4M-row output) and set the minimum heap of\ngraph500-22. The stream fails on a missing stats line, a mid-stream error or a truncated result. PROFILE,\nstatus checks and DDL stay on application/json. Checked: datagen outputs 6/6 valid with the published\ncompute times, LSQB 9/9 counts.\n\nMinimum-memory experiment switches: the driver stops when the view reports FAILED (with buildError);\nARCADEDB_CLEAN_STOP=1 stops the server gracefully so the view is persisted and reused; ARCADEDB_GC replaces\nZGC; BENCH_ALLOW_BATTERY=1 skips the AC wait (result still flagged); min_heap.py --compute-only passes on\nthe summary checks without the full-output export.\n\nResults (results-min-memory-11013-2026-10-30.md, chart docs/images/ram-arcadedb-neo4j-memgraph.svg),\ncontainer RAM for the full validated suite with default settings:\ndatagen-7_5-fb: ArcadeDB 2.24 GiB, Neo4j + GDS 2.59 GiB, Memgraph 25.63 GiB.\ngraph500-22: ArcadeDB 2.80 GiB, Neo4j + GDS 5.21 GiB, Memgraph out of memory at 32 GiB.\nAt rest on datagen: ArcadeDB 0.92 GiB, Neo4j 2.0 GiB. With a 128 MB page cache and a clean restart\nArcadeDB runs graph500-22 in 2.24 GiB; without the edge weights in the view, 1.46 GiB.",
          "timestamp": "2026-10-30T21:50:08Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ee2053afba59e3938e29a22df73268fb164cf2d"
        },
        "date": 1793675885916,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 94.702,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.703,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 73.514,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.633,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 73.514,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.379,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 73.514,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.177,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 73.514,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.436,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 73.514,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.425,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "1ee2053afba59e3938e29a22df73268fb164cf2d",
          "message": "Stream ArcadeDB results as NDJSON; re-measure minimum RAM after ArcadeDB #11013\n\nEvery row-returning call of the ArcadeDB drivers (Graphalytics and LSQB) now reads the result as NDJSON\n(Accept: application/x-ndjson, shared/arcadedb_http.stream_rows): the buffered application/json response\nbuilds the whole result in the server heap (about 1 GB for a 2.4M-row output) and set the minimum heap of\ngraph500-22. The stream fails on a missing stats line, a mid-stream error or a truncated result. PROFILE,\nstatus checks and DDL stay on application/json. Checked: datagen outputs 6/6 valid with the published\ncompute times, LSQB 9/9 counts.\n\nMinimum-memory experiment switches: the driver stops when the view reports FAILED (with buildError);\nARCADEDB_CLEAN_STOP=1 stops the server gracefully so the view is persisted and reused; ARCADEDB_GC replaces\nZGC; BENCH_ALLOW_BATTERY=1 skips the AC wait (result still flagged); min_heap.py --compute-only passes on\nthe summary checks without the full-output export.\n\nResults (results-min-memory-11013-2026-10-30.md, chart docs/images/ram-arcadedb-neo4j-memgraph.svg),\ncontainer RAM for the full validated suite with default settings:\ndatagen-7_5-fb: ArcadeDB 2.24 GiB, Neo4j + GDS 2.59 GiB, Memgraph 25.63 GiB.\ngraph500-22: ArcadeDB 2.80 GiB, Neo4j + GDS 5.21 GiB, Memgraph out of memory at 32 GiB.\nAt rest on datagen: ArcadeDB 0.92 GiB, Neo4j 2.0 GiB. With a 128 MB page cache and a clean restart\nArcadeDB runs graph500-22 in 2.24 GiB; without the edge weights in the view, 1.46 GiB.",
          "timestamp": "2026-10-30T21:50:08Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ee2053afba59e3938e29a22df73268fb164cf2d"
        },
        "date": 1793762250042,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 94.164,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.272,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 72.269,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 24.716,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 72.269,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.585,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 72.269,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 27.155,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 72.269,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.585,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 72.269,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.306,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1793848740661,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 100.292,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.655,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 79.409,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.28,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 79.409,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.421,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 79.409,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 25.113,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 79.409,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.507,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 79.409,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.126,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1793935047602,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 97.405,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.795,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 73.173,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.453,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 73.173,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.422,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 73.173,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.764,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 73.173,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 22.735,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 73.173,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 13.005,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794021327784,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 78.258,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.808,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 60.178,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 21.681,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 60.178,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.336,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 60.178,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 17.792,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 60.178,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.236,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 60.178,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.52,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794107897100,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 100.505,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.14,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 80.482,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.16,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 80.482,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.352,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 80.482,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 29.631,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 80.482,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.138,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 80.482,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 13.144,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794194358055,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 101.153,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.874,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 82.927,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 27.016,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 82.927,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 11.211,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 82.927,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 24.188,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 82.927,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.891,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 82.927,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 14.362,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794280567198,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 78.678,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 13.687,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 62.197,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 21.518,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 62.197,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.183,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 62.197,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.5,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 62.197,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.821,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 62.197,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.367,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794367054202,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 92.328,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.12,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 78.244,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 27.163,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 78.244,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.96,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 78.244,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.89,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 78.244,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 24.78,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 78.244,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.305,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794453302385,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 65.872,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 11.805,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 50.64,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 18.545,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 50.64,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.387,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 50.64,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 16.051,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 50.64,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.957,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 50.64,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.048,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794539775660,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 77.891,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.079,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 67.988,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.08,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 67.988,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.596,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 67.988,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.327,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 67.988,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.397,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 67.988,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.462,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794626139407,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 77.23,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.228,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 63.46,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.097,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 63.46,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.401,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 63.46,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.418,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 63.46,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.857,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 63.46,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.455,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "github-actions[bot]",
            "username": "github-actions[bot]",
            "email": "41898282+github-actions[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c2cc29a6275a257a64da32ae0d5e6f554931d52a",
          "message": "Bump ladybug from 0.21.2 to 0.22.0 (#38) [skip ci]\n\nBumps [ladybug](https://github.com/LadybugDB/ladybug) from 0.21.2 to 0.22.0.\n<details>\n<summary>Release notes</summary>\n<p><em>Sourced from <a href=\"https://github.com/LadybugDB/ladybug/releases\">ladybug's releases</a>.</em></p>\n<blockquote>\n<h2>Release 0.22.0</h2>\n<h2>What's Changed</h2>\n<ul>\n<li>fix(storage): refresh node group scan state after a checkpoint by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1094\">LadybugDB/ladybug#1094</a></li>\n<li>fix(storage): validate disk array and overflow page indices by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1095\">LadybugDB/ladybug#1095</a></li>\n<li>fix(aggregate): return [] instead of null for collect() on empty/all-null input by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1100\">LadybugDB/ladybug#1100</a></li>\n<li>c_api: add lbug_value_create_blob function to C API by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1103\">LadybugDB/ladybug#1103</a></li>\n<li>fix(binder): allow implicit cast STRING -&gt; UUID (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1102\">#1102</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1106\">LadybugDB/ladybug#1106</a></li>\n<li>feat: minimal engine enablers for the GQL extension (incl. standalone-call rewrite batch fix) by <a href=\"https://github.com/chiangchenghsin-hash\"><code>@​chiangchenghsin-hash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1104\">LadybugDB/ladybug#1104</a></li>\n<li>fix(storage): harden checkpoint crash recovery by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1099\">LadybugDB/ladybug#1099</a></li>\n<li>fix(storage): harden checkpoint crash recovery (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1098\">#1098</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1107\">LadybugDB/ladybug#1107</a></li>\n<li>fix(storage): detect stale pre-0.21 string hash indexes loudly (Fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1092\">#1092</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1108\">LadybugDB/ladybug#1108</a></li>\n<li>fix(storage): don't zero CSR header and length-chunk buffers by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1114\">LadybugDB/ladybug#1114</a></li>\n<li>fix(storage): bounds-check disk array updates in release builds by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1115\">LadybugDB/ladybug#1115</a></li>\n<li>fix(csv): remove shadowed variable in dialect detection by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1124\">LadybugDB/ladybug#1124</a></li>\n<li>Grouped aggregate over variable-length paths without materializing walks by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1080\">LadybugDB/ladybug#1080</a></li>\n<li>fix(planner): range selectivity from observed column min/max by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1126\">LadybugDB/ladybug#1126</a></li>\n<li>fix(posix): query F_GETLK before close and split lock error messages by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1131\">LadybugDB/ladybug#1131</a></li>\n<li>fix(processor): keep the child's selection vector intact in hash join build by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1119\">LadybugDB/ladybug#1119</a></li>\n<li>fix(opt): skip grouped reachable-count rewrite with rel predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1133\">LadybugDB/ladybug#1133</a></li>\n<li>fix(storage): clean stale spill file lazily after lock is held by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1132\">LadybugDB/ladybug#1132</a></li>\n<li>fix(gds): emit single length-0 row when closed walks fail node predicate by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1134\">LadybugDB/ladybug#1134</a></li>\n<li>fix(storage): drop unused selVector capture in ColumnStats::updateMinMax by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1138\">LadybugDB/ladybug#1138</a></li>\n<li>fix(storage): keep rel scans on the CSR state they started with by <a href=\"https://github.com/kory-io\"><code>@​kory-io</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1116\">LadybugDB/ladybug#1116</a></li>\n<li>fix(test): make vfs + checkpoint tests work on Windows by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1139\">LadybugDB/ladybug#1139</a></li>\n<li>fix(planner): slim scalar-seeded chain for correlated PK equalities by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1125\">LadybugDB/ladybug#1125</a></li>\n<li>fix(storage): pad uncompressed flush buffer to allocated page range on disk by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1091\">LadybugDB/ladybug#1091</a></li>\n<li>fix(processor): don't re-materialize probe-side exprs as join payloads by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1137\">LadybugDB/ladybug#1137</a></li>\n<li>fix(processor): do not compact flat join keys' selection vectors on null by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1141\">LadybugDB/ladybug#1141</a></li>\n<li>fix(binder): allow aggregating a value derived from an earlier aggregate by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1118\">LadybugDB/ladybug#1118</a></li>\n<li>fix(wal): tag WAL records with their owning catalog and route replay per owner by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1113\">LadybugDB/ladybug#1113</a></li>\n<li>fix(fs): resolve UTF-8 paths as Unicode on Windows by <a href=\"https://github.com/es-alficody\"><code>@​es-alficody</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1144\">LadybugDB/ladybug#1144</a></li>\n<li>fix(storage): version column min/max stats as STORAGE_VERSION_48 by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1150\">LadybugDB/ladybug#1150</a></li>\n<li>fix(processor): null the current row when SET returns a NULL value (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1136\">#1136</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1146\">LadybugDB/ladybug#1146</a></li>\n<li>perf(wal): cache last owner catalog across replayed records by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1147\">LadybugDB/ladybug#1147</a></li>\n<li>feat(binder): fold arithmetic identities to expose index scans by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1151\">LadybugDB/ladybug#1151</a></li>\n<li>feat(function): add list_has_any for list overlap checks by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1154\">LadybugDB/ladybug#1154</a></li>\n<li>perf(transaction): resolve a node's local row with one local-table lookup by <a href=\"https://github.com/aikins01\"><code>@​aikins01</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1155\">LadybugDB/ladybug#1155</a></li>\n<li>fix(planner): resolve segfault in mapExpressionsScan when enable_plan_optimizer is false (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1142\">#1142</a>) by <a href=\"https://github.com/Tyagiquamar\"><code>@​Tyagiquamar</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1148\">LadybugDB/ladybug#1148</a></li>\n<li>chore(planner): add an explanatory comment by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1167\">LadybugDB/ladybug#1167</a></li>\n<li>fix(main): reset useInternalCatalogEntry on exception paths (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1162\">#1162</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1164\">LadybugDB/ladybug#1164</a></li>\n<li>feat(function): add list_min and list_max for list extrema by <a href=\"https://github.com/mvanhorn\"><code>@​mvanhorn</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1157\">LadybugDB/ladybug#1157</a></li>\n<li>fix(catalog): look up replayed macro drops in the macros set (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1163\">#1163</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1165\">LadybugDB/ladybug#1165</a></li>\n<li>fix(table): reset file-scan shared state on cached plan reuse (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1161\">#1161</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1168\">LadybugDB/ladybug#1168</a></li>\n<li>fix(prepared): rebind cached plans when catalog version changes (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1158\">#1158</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1169\">LadybugDB/ladybug#1169</a></li>\n<li>fix(wal): remove storage index holder when replaying DROP INDEX (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1152\">#1152</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1166\">LadybugDB/ladybug#1166</a></li>\n<li>fix(catalog): guard columnIDs against checkpoint vacuum race (fixes <a href=\"https://redirect.github.com/LadybugDB/ladybug/issues/1160\">#1160</a>) by <a href=\"https://github.com/adsharma\"><code>@​adsharma</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1170\">LadybugDB/ladybug#1170</a></li>\n<li>perf(binder): leave large constant lists unfolded by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1189\">LadybugDB/ladybug#1189</a></li>\n<li>fix(parquet): do not write field values for a NULL STRUCT by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1178\">LadybugDB/ladybug#1178</a></li>\n<li>fix(arrow): keep child arrays aligned for NULL nested values by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1179\">LadybugDB/ladybug#1179</a></li>\n<li>fix(storage): read ART primary-key indexes written by 0.17 by <a href=\"https://github.com/zahariash\"><code>@​zahariash</code></a> in <a href=\"https://redirect.github.com/LadybugDB/ladybug/pull/1180\">LadybugDB/ladybug#1180</a></li>\n</ul>\n<!-- raw HTML omitted -->\n</blockquote>\n<p>... (truncated)</p>\n</details>\n<details>\n<summary>Commits</summary>\n<ul>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/4ca22377b85a33a10247410fe3944a5224b1169d\"><code>4ca2237</code></a> fix(storage): widen both zone-map bounds when a write exceeds both</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/d348c6cf738fe2c33573d82beabd4c0020371af3\"><code>d348c6c</code></a> fix(function): throw BinderException for non-path LENGTH() input</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/72838e6b7919c335be9858d23e5a9493b0960bd2\"><code>72838e6</code></a> fix(function): route scalar list-slice through STRING implicit cast</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/134dcda8c08c2d0ae5fdc93ae201b695067e588f\"><code>134dcda</code></a> fix(binder): map COPY FROM subquery columns by position</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/25098848238fdd2ab0b394a70da6cc425215fd7f\"><code>2509884</code></a> test(copy): add reproducer for COPY FROM subquery reusing a variable</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/b14e2f88ecde61746ac9849928a0926f1b657a9a\"><code>b14e2f8</code></a> perf(optimizer): mask Intersect's probe scans with its build-side keys</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/339bd6ddab190379f3f08eba21d87a337736890c\"><code>339bd6d</code></a> perf(processor): reuse Intersect's per-probe scratch buffers</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/7bcc47d3b3c10f36576ab79c608fe89ffbf27ccd\"><code>7bcc47d</code></a> fix(planner): cap a lookup join by its flat outer rows</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/a8739f514d36f44ec61ad93aefceb96a5afe248b\"><code>a8739f5</code></a> style(optimizer): say why the NULL-key walk passes other operators through</li>\n<li><a href=\"https://github.com/LadybugDB/ladybug/commit/09aff4df1b6159491675024e18b733a7df8eb4ff\"><code>09aff4d</code></a> perf(planner): return a hash join's conditions by const reference</li>\n<li>Additional commits viewable in <a href=\"https://github.com/LadybugDB/ladybug/compare/v0.21.2...v0.22.0\">compare view</a></li>\n</ul>\n</details>\n<br />\n\n\n[![Dependabot compatibility score](https://dependabot-badges.githubapp.com/badges/compatibility_score?dependency-name=ladybug&package-manager=pip&previous-version=0.21.2&new-version=0.22.0)](https://docs.github.com/en/github/managing-security-vulnerabilities/about-dependabot-security-updates#about-compatibility-scores)\n\nDependabot will resolve any conflicts with this PR as long as you don't alter it yourself. You can also trigger a rebase manually by commenting `@dependabot rebase`.\n\n[//]: # (dependabot-automerge-start)\n[//]: # (dependabot-automerge-end)\n\n---\n\n<details>\n<summary>Dependabot commands and options</summary>\n<br />\n\nYou can trigger Dependabot actions by commenting on this PR:\n- `@dependabot rebase` will rebase this PR\n- `@dependabot recreate` will recreate this PR, overwriting any edits that have been made to it\n- `@dependabot show <dependency name> ignore conditions` will show all of the ignore conditions of the specified dependency\n- `@dependabot ignore this major version` will close this PR and stop Dependabot creating any more for this major version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this minor version` will close this PR and stop Dependabot creating any more for this minor version (unless you reopen the PR or upgrade to it yourself)\n- `@dependabot ignore this dependency` will close this PR and stop Dependabot creating any more for this dependency (unless you reopen the PR or upgrade to it yourself)\n\n\n</details>",
          "timestamp": "2026-11-04T08:14:47Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/c2cc29a6275a257a64da32ae0d5e6f554931d52a"
        },
        "date": 1794712541746,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 65.548,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 14.204,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 54.374,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 18.473,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 54.374,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.456,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 54.374,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.991,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 54.374,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.054,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 54.374,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.44,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c",
          "message": "Added TigerGraph in the notes",
          "timestamp": "2026-11-15T05:59:59Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c"
        },
        "date": 1794799001891,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 66.509,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 12.582,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 49.874,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 19.547,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 49.874,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.864,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 49.874,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.871,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 49.874,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.651,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 49.874,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.468,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c",
          "message": "Added TigerGraph in the notes",
          "timestamp": "2026-11-15T05:59:59Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c"
        },
        "date": 1794971899945,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 97.993,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.992,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 80.767,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 28.1,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 80.767,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.367,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 80.767,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 28.065,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 80.767,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.076,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 80.767,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 13.691,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c",
          "message": "Added TigerGraph in the notes",
          "timestamp": "2026-11-15T05:59:59Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c"
        },
        "date": 1795058293054,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 94.999,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.104,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 71.963,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.689,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 71.963,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.107,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 71.963,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.525,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 71.963,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.418,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 71.963,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.304,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c",
          "message": "Added TigerGraph in the notes",
          "timestamp": "2026-11-15T05:59:59Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c"
        },
        "date": 1795144554556,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 79.613,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.065,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 62.844,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.184,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 62.844,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.955,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 62.844,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.894,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 62.844,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.319,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 62.844,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.442,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c",
          "message": "Added TigerGraph in the notes",
          "timestamp": "2026-11-15T05:59:59Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/67bd57f5bc4857e27386476bcbdfa7bdd9e8ef2c"
        },
        "date": 1795231048221,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 93.035,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.202,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 76.383,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.181,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 76.383,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.489,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 76.383,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.9,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 76.383,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 26.251,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 76.383,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.847,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795317543233,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.373,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.188,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 62.8,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.737,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 62.8,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.376,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 62.8,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.916,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 62.8,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.37,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 62.8,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.621,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795403851136,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 84.398,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.681,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 62.908,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 34.849,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 62.908,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.614,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 62.908,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.327,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 62.908,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.913,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 62.908,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.608,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795490202825,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 82.991,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.763,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 61.256,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.868,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 61.256,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.242,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 61.256,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.379,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 61.256,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.909,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 61.256,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.81,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795576572226,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 77.759,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 23.286,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 57.444,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.765,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 57.444,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.663,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 57.444,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.214,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 57.444,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.158,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 57.444,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.974,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795749416388,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 67.1,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.638,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 52.4,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 22.733,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 52.4,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.235,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 52.4,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.535,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 52.4,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.971,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 52.4,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.657,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795835792620,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 87.789,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.323,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 64.223,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 33.823,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 64.223,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.739,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 64.223,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.531,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 64.223,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.755,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 64.223,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.754,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1795922207379,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 84.399,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.439,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 72.422,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 34.521,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 72.422,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.536,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 72.422,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.426,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 72.422,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.93,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 72.422,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.892,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796182560538,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 69.24,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.197,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 52.112,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.616,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 52.112,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.138,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 52.112,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 17.725,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 52.112,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.872,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 52.112,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.878,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796267855565,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 63.226,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.189,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 50.963,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.912,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 50.963,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.678,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 50.963,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.99,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 50.963,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.995,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 50.963,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.926,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796354180835,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 70.027,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.702,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 52.685,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.194,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 52.685,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.15,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 52.685,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.494,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 52.685,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.633,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 52.685,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.199,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796440547610,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 83.888,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 20.96,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 61.55,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.001,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 61.55,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.522,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 61.55,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.687,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 61.55,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.966,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 61.55,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.187,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796526940852,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 75.851,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.868,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 56.269,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.721,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 56.269,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.374,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 56.269,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.683,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 56.269,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.735,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 56.269,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.955,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796613348387,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 62.232,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.735,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 44.479,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.029,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 44.479,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.144,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 44.479,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.025,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 44.479,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.287,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 44.479,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.42,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796699711745,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 64.117,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.369,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 48.633,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 27.379,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 48.633,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.672,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 48.633,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.854,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 48.633,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.004,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 48.633,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.507,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796786192092,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 57.894,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 14.687,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 45.132,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 24.221,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 45.132,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.175,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 45.132,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.364,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 45.132,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 16.258,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 45.132,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.495,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796872662698,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 70.281,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.394,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 53.443,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 28.844,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 53.443,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.945,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 53.443,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 20.107,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 53.443,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.677,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 53.443,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.501,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1796959127326,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 75.168,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 28.03,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 59.951,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 30.173,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 59.951,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.664,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 59.951,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.501,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 59.951,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.304,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 59.951,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.123,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797045322413,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 58.473,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 14.209,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 44.062,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 24.387,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 44.062,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.534,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 44.062,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 13.845,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 44.062,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 15.685,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 44.062,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.713,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797131874278,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 66.411,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.157,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 47.071,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.954,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 47.071,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.253,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 47.071,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 16.076,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 47.071,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 17.92,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 47.071,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.95,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797218313681,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 67.528,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.361,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 48.772,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 24.082,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 48.772,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.816,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 48.772,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 16.326,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 48.772,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.272,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 48.772,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.56,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797304632051,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 66.984,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.055,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 52.874,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.157,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 52.874,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.295,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 52.874,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.66,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 52.874,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 17.122,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 52.874,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.722,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797390915468,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 71.335,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 18.755,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 54.179,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 25.647,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 54.179,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.709,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 54.179,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.17,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 54.179,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.509,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 54.179,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.289,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797477291939,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 73.848,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.638,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 54.388,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.031,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 54.388,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.251,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 54.388,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.496,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 54.388,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.129,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 54.388,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.152,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797563770605,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.389,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.613,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 64.009,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 34.171,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 64.009,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.143,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 64.009,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.385,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 64.009,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 22.015,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 64.009,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.166,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797650052807,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 63.658,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.192,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 46.571,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.579,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 46.571,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 46.571,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.86,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 46.571,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.611,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 46.571,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.492,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797736595206,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 90.503,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 23.323,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 68.653,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 35.591,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 68.653,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.157,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 68.653,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 22.333,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 68.653,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 22.2,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 68.653,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.195,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "1ecc081fa55141709af9ce4b72b78e9c8afafe8c",
          "message": "Bump com.arcadedb:arcadedb-engine from 26.10.2 to 26.11.1 (#44) [skip ci]\n\nBumps [com.arcadedb:arcadedb-engine](https://github.com/ArcadeData/arcadedb) from 26.10.2 to 26.11.1.\n- [Release notes](https://github.com/ArcadeData/arcadedb/releases)\n- [Changelog](https://github.com/ArcadeData/arcadedb/blob/main/docs/release-26.11.1.md)\n- [Commits](https://github.com/ArcadeData/arcadedb/compare/26.10.2...26.11.1)\n\n---\nupdated-dependencies:\n- dependency-name: com.arcadedb:arcadedb-engine\n  dependency-version: 26.11.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-21T17:04:16Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/1ecc081fa55141709af9ce4b72b78e9c8afafe8c"
        },
        "date": 1797822960630,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 63.071,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.551,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 48.863,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.808,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 48.863,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.173,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 48.863,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 16.511,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 48.863,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.164,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 48.863,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.695,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1797909305979,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 66.025,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 16.132,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 49.714,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 27.447,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 49.714,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.46,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 49.714,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 17.978,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 49.714,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.686,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 49.714,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.915,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1797995797689,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 86.091,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 19.12,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 69.812,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 31.035,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 69.812,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.187,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 69.812,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.084,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 69.812,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 25.025,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 69.812,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.785,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798082144593,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 82.606,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.868,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 60.27,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 28.437,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 60.27,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.338,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 60.27,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.317,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 60.27,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 21.388,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 60.27,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.594,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798168518859,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 66.315,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 15.89,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 49.847,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.637,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 49.847,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.798,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 49.847,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 15.861,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 49.847,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.247,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 49.847,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 9.99,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798255005788,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 88.453,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.767,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 64.052,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 37.978,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 64.052,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 10.203,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 64.052,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 23.144,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 64.052,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 22.912,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 64.052,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 12.539,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798341329086,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 72.681,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.726,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 56.642,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.248,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 56.642,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.559,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 56.642,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.526,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 56.642,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.624,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 56.642,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.439,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798427778764,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 72.964,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.397,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 57.31,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.216,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 57.31,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.12,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 57.31,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.174,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 57.31,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 18.915,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 57.31,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.337,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798514268192,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.43,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 21.012,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 61.793,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 29.107,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 61.793,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.579,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 61.793,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 21.278,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 61.793,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 20.883,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 61.793,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.942,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798600465828,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 63.341,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 14.143,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 46.763,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 21.032,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 46.763,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 7.61,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 46.763,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.75,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 46.763,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 17.401,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 46.763,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.363,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798686890515,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 72.1,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 17.957,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 55.343,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 26.827,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 55.343,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 8.427,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 55.343,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 18.162,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 55.343,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 19.115,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 55.343,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 10.108,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798773395045,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 85.811,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 22.092,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 68.259,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 28.287,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 68.259,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 9.393,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 68.259,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 19.866,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 68.259,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 23.417,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 68.259,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 11.527,
            "unit": "s"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "committer": {
            "name": "Luca Garulli",
            "username": "lvca",
            "email": "lvca@users.noreply.github.com"
          },
          "id": "3565df036db6dcf2e904a0a678dbd039322bec4b",
          "message": "Show OrientDB and YouTrackDB LSQB results with a 50-minute limit per query\n\nORIENT_LSQB_TIMEOUT (seconds, at least 300) raises the per-call limit and the watchdog of the\norient-family LSQB runner for an experiment; the JSON is flagged _extended_limit_s and the log\nprints a NOTE. Run once on 2026-12-21 with 3000 s on the loaded data: OrientDB now answers Q1\n(1240 s) and Q6 (2555 s), YouTrackDB Q3 (1136 s) and Q6 (751 s); Q9 times out on both, Q3 also on\nOrientDB. Every answered count matches the official one.\n\nThe two README rows (and the same rows on docs/benchmark-lsqb.md) show the 50-minute run, marked\nwith a footnote that says the limit differs from the 5 minutes of every other row. New results file\nwith the raw numbers, warm-ups, memory and the ArcadeDB columns of the earlier runs (not re-run).",
          "timestamp": "2026-12-21T15:59:45Z",
          "url": "https://github.com/ArcadeData/ldbc_graphalytics_platforms_arcadedb/commit/3565df036db6dcf2e904a0a678dbd039322bec4b"
        },
        "date": 1798859696595,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "SSSP load",
            "value": 59.595,
            "unit": "s"
          },
          {
            "name": "SSSP processing",
            "value": 14.187,
            "unit": "s"
          },
          {
            "name": "CDLP load",
            "value": 43.512,
            "unit": "s"
          },
          {
            "name": "CDLP processing",
            "value": 23.52,
            "unit": "s"
          },
          {
            "name": "PR load",
            "value": 43.512,
            "unit": "s"
          },
          {
            "name": "PR processing",
            "value": 6.092,
            "unit": "s"
          },
          {
            "name": "BFS load",
            "value": 43.512,
            "unit": "s"
          },
          {
            "name": "BFS processing",
            "value": 14.719,
            "unit": "s"
          },
          {
            "name": "LCC load",
            "value": 43.512,
            "unit": "s"
          },
          {
            "name": "LCC processing",
            "value": 15.629,
            "unit": "s"
          },
          {
            "name": "WCC load",
            "value": 43.512,
            "unit": "s"
          },
          {
            "name": "WCC processing",
            "value": 8.712,
            "unit": "s"
          }
        ]
      }
    ]
  }
}