import json
import logging
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

# Ensure required environment variables and writable HOME are set before importing main
os.environ["HOME"] = tempfile.gettempdir()
os.environ.setdefault("BASE_PATH", tempfile.gettempdir())
os.environ.setdefault("SPOTIPY_CLIENT_ID", "test_client_id")
os.environ.setdefault("SPOTIPY_CLIENT_SECRET", "test_client_secret")
os.environ.setdefault("USERNAME", "test_user")

import main


class FakeSong:
    def __init__(self, name, artists):
        self.name = name
        self.artists = artists
        self.artist = artists[0] if artists else ""

    @property
    def display_name(self):
        return f"{', '.join(self.artists)} - {self.name}"


class TestSpotdlSync(unittest.TestCase):
    def setUp(self):
        self.sync = main.SpotdlSync(audio_format="m4a", bitrate="disable")

    def test_download_missing_songs_all_succeed(self):
        songs = [FakeSong("Track A", ["Artist 1"]), FakeSong("Track B", ["Artist 2"])]
        spotdl_mock = MagicMock()
        spotdl_mock.download_songs.return_value = [
            (songs[0], Path("/tmp/a.m4a")),
            (songs[1], Path("/tmp/b.m4a")),
        ]

        downloaded, errors, rate_limited = self.sync._download_missing_songs(spotdl_mock, songs)
        self.assertEqual((downloaded, errors, rate_limited), (2, 0, False))

    def test_download_missing_songs_partial_failure_and_omitted(self):
        songs = [
            FakeSong("Track A", ["Artist 1"]),
            FakeSong("Track B", ["Artist 2"]),
            FakeSong("Track C", ["Artist 3"]),
        ]
        spotdl_mock = MagicMock()
        # Track B failed (None), Track C omitted from results
        spotdl_mock.download_songs.return_value = [
            (songs[0], Path("/tmp/a.m4a")),
            (songs[1], None),
        ]

        downloaded, errors, rate_limited = self.sync._download_missing_songs(spotdl_mock, songs)
        self.assertEqual((downloaded, errors, rate_limited), (1, 2, False))

    def test_download_missing_songs_detects_429_log(self):
        songs = [FakeSong("Track A", ["Artist 1"])]
        spotdl_logger = logging.getLogger("spotdl")
        initial_handlers = list(spotdl_logger.handlers)

        def fake_download(chunk):
            spotdl_logger.error("HTTP Error 429: Too Many Requests")
            return [(chunk[0], None)]

        spotdl_mock = MagicMock()
        spotdl_mock.download_songs.side_effect = fake_download

        downloaded, errors, rate_limited = self.sync._download_missing_songs(spotdl_mock, songs)
        self.assertEqual((downloaded, errors, rate_limited), (0, 1, True))
        self.assertEqual(spotdl_logger.handlers, initial_handlers)

    def test_snapshot_not_updated_on_partial_sync(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            base_dir = tmp_path / "music"
            playlist_dir = base_dir / "Flow"
            playlist_dir.mkdir(parents=True)
            # Pre-existing local file
            (playlist_dir / "Artist 1 - Existing.m4a").write_bytes(b"audio")

            map_file = tmp_path / "snapshot_map.json"
            map_file.write_text(json.dumps({"Flow": {"snapshot_id": "old_snap", "url": "http://x"}}))

            songs = [
                FakeSong("Existing", ["Artist 1"]),
                FakeSong("Missing Track", ["Artist 2"]),
            ]

            with (
                patch.object(main, "BASE_PATH", base_dir),
                patch.object(main, "MAP_FILE", map_file),
                patch.object(self.sync.spotify, "check_initial_rate_limit", return_value=True),
                patch.object(
                    self.sync.spotify,
                    "get_all_playlists",
                    return_value={
                        "Flow": {
                            "snapshot_id": "new_snap",
                            "url": "https://open.spotify.com/playlist/test",
                            "track_count": 2,
                        }
                    },
                ),
                patch.object(main, "Spotdl") as spotdl_cls,
                patch.object(main.Playlist, "get_metadata", return_value=(None, songs)),
                patch.object(
                    main,
                    "create_file_name",
                    side_effect=lambda s, fmt, ext: Path(f"{', '.join(s.artists)} - {s.name}.{ext}"),
                ),
                patch("builtins.input", return_value="1"),
                patch.object(main, "deduplicate_tracks"),
            ):
                spotdl_cls.return_value.download_songs.return_value = [(songs[1], None)]
                self.sync.run()

            saved = json.loads(map_file.read_text())
            self.assertEqual(saved["Flow"]["snapshot_id"], "old_snap")

    def test_snapshot_updated_when_all_tracks_succeed(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            base_dir = tmp_path / "music"
            playlist_dir = base_dir / "Flow"
            playlist_dir.mkdir(parents=True)

            map_file = tmp_path / "snapshot_map.json"
            songs = [FakeSong("Track A", ["Artist 1"])]

            def fake_download(chunk):
                out = playlist_dir / "Artist 1 - Track A.m4a"
                out.write_bytes(b"audio")
                return [(chunk[0], out)]

            with (
                patch.object(main, "BASE_PATH", base_dir),
                patch.object(main, "MAP_FILE", map_file),
                patch.object(self.sync.spotify, "check_initial_rate_limit", return_value=True),
                patch.object(
                    self.sync.spotify,
                    "get_all_playlists",
                    return_value={
                        "Flow": {
                            "snapshot_id": "new_snap",
                            "url": "https://open.spotify.com/playlist/test",
                            "track_count": 1,
                        }
                    },
                ),
                patch.object(main, "Spotdl") as spotdl_cls,
                patch.object(main.Playlist, "get_metadata", return_value=(None, songs)),
                patch.object(
                    main,
                    "create_file_name",
                    side_effect=lambda s, fmt, ext: Path(f"{', '.join(s.artists)} - {s.name}.{ext}"),
                ),
                patch("builtins.input", return_value="1"),
                patch.object(main, "deduplicate_tracks"),
            ):
                spotdl_cls.return_value.download_songs.side_effect = fake_download
                self.sync.run()

            saved = json.loads(map_file.read_text())
            self.assertEqual(saved["Flow"]["snapshot_id"], "new_snap")

    def test_save_snapshot_entry_merges_concurrent_updates(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            map_file = Path(tmpdir) / "snapshot_map.json"
            # Simulate another process having already updated "Dubstep" on disk
            map_file.write_text(json.dumps({"Dubstep": {"snapshot_id": "snap_dubstep"}}))
            stale_local_map = {}

            with patch.object(main, "MAP_FILE", map_file):
                self.sync._save_snapshot_entry("Flow", {"snapshot_id": "snap_flow"}, stale_local_map)

            saved = json.loads(map_file.read_text())
            self.assertEqual(saved["Dubstep"]["snapshot_id"], "snap_dubstep")
            self.assertEqual(saved["Flow"]["snapshot_id"], "snap_flow")

    def test_filter_missing_songs_does_not_false_match_unknown_artist_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            d = Path(tmpdir)
            # Local file without " - " has no parsed artist
            (d / "Home.m4a").write_bytes(b"audio")
            _, exact_stems, title_index = self.sync._index_local_directory(d)

            song = FakeSong("Home", ["Different Artist"])
            with patch.object(
                main,
                "create_file_name",
                return_value=Path("Different Artist - Home.m4a"),
            ):
                missing = self.sync._filter_missing_songs([song], exact_stems, title_index)
            self.assertEqual(len(missing), 1)

    def test_get_all_playlists_disambiguates_duplicate_names(self):
        client = main.SpotifyClient()
        client.username = "test_user"
        with patch.object(
            client.sp,
            "current_user_playlists",
            return_value={
                "items": [
                    {
                        "id": "111111aaaa",
                        "name": "Chill",
                        "owner": {"id": "test_user"},
                        "external_urls": {"spotify": "https://open.spotify.com/playlist/111111aaaa"},
                        "snapshot_id": "snap1",
                        "tracks": {"total": 10},
                    },
                    {
                        "id": "222222bbbb",
                        "name": "Chill",
                        "owner": {"id": "test_user"},
                        "external_urls": {"spotify": "https://open.spotify.com/playlist/222222bbbb"},
                        "snapshot_id": "snap2",
                        "tracks": {"total": 20},
                    },
                ],
                "next": None,
            },
        ):
            result = client.get_all_playlists()

        self.assertIn("Chill", result)
        self.assertIn("Chill (222222)", result)
        self.assertEqual(len(result), 2)

    def test_run_handles_eof_on_input_cleanly(self):
        with (
            patch.object(self.sync.spotify, "check_initial_rate_limit", return_value=True),
            patch.object(self.sync.spotify, "get_all_playlists", return_value={}),
            patch.object(main, "MAP_FILE", Path(tempfile.gettempdir()) / "nonexistent_map.json"),
            patch("builtins.input", side_effect=EOFError),
        ):
            self.sync.run()  # Should return cleanly without raising EOFError


class TestCleanTitle(unittest.TestCase):
    def test_preserves_distinct_versions(self):
        orig = main.clean_title("Welcome to London - J.Sparrow Remix")
        inst = main.clean_title("Welcome to London - J.Sparrow Remix (Instrumental)")
        self.assertNotEqual(orig, inst)

        live = main.clean_title("Song Name (Live)")
        studio = main.clean_title("Song Name")
        self.assertNotEqual(live, studio)

    def test_strips_noise_and_featuring(self):
        t1 = main.clean_title("Bring Them All  Holy Grime (feat. Devlin)")
        t2 = main.clean_title("Bring Them All Holy Grime (feat. Devlin) [Official Audio]")
        self.assertEqual(t1, t2)
        self.assertEqual(t1, "bringthemallholygrime")

    def test_unicode_titles_and_artists_not_collapsed(self):
        self.assertEqual(main.clean_title("夜に駆ける"), "夜に駆ける")
        self.assertEqual(main.clean_title("群青"), "群青")
        self.assertNotEqual(main.clean_title("夜に駆ける"), main.clean_title("群青"))
        self.assertEqual(main.clean_artist("ずっと真夜中でいいのに"), {"ずっと真夜中でいいのに"})
        self.assertEqual(main.clean_artist("ØZI"), {"øzi"})


if __name__ == "__main__":
    unittest.main()
