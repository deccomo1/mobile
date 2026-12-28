import Foundation
import Observation
import UIKit

struct DesktopLibraryPayload: Codable, Sendable {
    struct TrackItem: Codable, Sendable {
        var id: String
        var title: String
        var artists: [String]
        var album: String
        var albumArtist: String
        var albumId: String
        var trackNumber: Int
        var discNumber: Int
        var durationMs: Int64
        var format: String
        var lossless: Bool
        var releaseDate: String?
        var isrc: String?
        var streamUrl: String
        var coverUrl: String?
    }

    struct AlbumItem: Codable, Sendable {
        var id: String
        var title: String
        var artist: String
        var releaseDate: String?
        var trackIds: [String]
        var coverUrl: String?
    }

    var version: Int
    var name: String
    var generatedAt: Int64
    var tracks: [TrackItem]
    var albums: [AlbumItem]
}

typealias DesktopStreamSource = (url: URL, format: String, lossless: Bool)

final class DesktopStreams: @unchecked Sendable {
    static let shared = DesktopStreams()

    private struct Entry {
        let url: URL
        let format: String
        let lossless: Bool
    }

    private let lock = NSLock()
    private var remote: [String: Entry] = [:]
    private var local: [String: Entry] = [:]

    private static func entry(_ source: DesktopStreamSource) -> Entry {
        Entry(url: source.url, format: source.format, lossless: source.lossless)
    }

    func replace(remote nextRemote: [String: DesktopStreamSource], local nextLocal: [String: DesktopStreamSource]) {
        lock.lock()
        defer { lock.unlock() }
        remote = nextRemote.mapValues(Self.entry)
        local = nextLocal.mapValues(Self.entry)
    }

    func setLocal(trackId: String, url: URL, format: String, lossless: Bool) {
        lock.lock()
        defer { lock.unlock() }
        local[trackId] = Entry(url: url, format: format, lossless: lossless)
    }

    func removeLocal(trackId: String) {
        lock.lock()
        defer { lock.unlock() }
        local[trackId] = nil
    }

    func clearLocal() {
        lock.lock()
        defer { lock.unlock() }
        local.removeAll()
    }

    func clear() {
        lock.lock()
        remote.removeAll()
        local.removeAll()
        lock.unlock()
    }

    func isDesktop(_ trackId: String) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        return local[trackId] != nil || remote[trackId] != nil
    }

    func isLocal(_ trackId: String) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        return local[trackId] != nil
    }

    func streamInfo(trackId: String, quality: StreamQuality) -> StreamInfo? {
        lock.lock()
        defer { lock.unlock() }
        guard let entry = local[trackId] ?? remote[trackId] else { return nil }
        return StreamInfo(
            url: entry.url,
            format: entry.format,
            source: "Local Files",
            lossless: entry.lossless,
            bitrate: nil,
            quality: quality,
            excluded: 0,
            choice: nil,
            resolvedAt: Int64(Date().timeIntervalSince1970 * 1000)
        )
    }
}

enum DesktopLibraryError: LocalizedError {
    case badAddress
    case missingCode
    case unauthorized
    case notReady
    case server(Int)
    case downloadFailed

    var errorDescription: String? {
        switch self {
        case .badAddress:
            String(localized: "Enter a valid desktop address, like http://192.168.1.20:48321")
        case .missingCode:
            String(localized: "Enter the pairing code shown in Monochrome Desktop.")
        case .unauthorized:
            String(localized: "Pairing code is incorrect. Check Monochrome Desktop → Library → Local Files.")
        case .notReady:
            String(localized: "Monochrome Desktop is still scanning the shared folder. Try again in a moment.")
        case .server(let code):
            String(localized: "Desktop returned an error (\(code)).")
        case .downloadFailed:
            String(localized: "Couldn't download this track from Monochrome Desktop.")
        }
    }
}

enum DesktopDownloadStatus: Equatable {
    case downloading
    case downloaded
}

@MainActor
@Observable
final class DesktopLibraryStore {
    private(set) var configured = false
    private(set) var loading = false
    private(set) var loaded = false
    private(set) var name = ""
    private(set) var tracks: [Track] = []
    private(set) var albums: [Album] = []
    private(set) var albumTracks: [String: [Track]] = [:]
    private(set) var error: String?
    private(set) var lastAddress = ""
    private(set) var lastToken = ""
    private(set) var downloadStatus: [String: DesktopDownloadStatus] = [:]
    private var collectionDownloads = 0

    @ObservationIgnored private let defaults = UserDefaults.standard
    @ObservationIgnored private var baseURL: URL?
    @ObservationIgnored private var token = ""
    @ObservationIgnored private var formats: [String: (format: String, lossless: Bool)] = [:]
    @ObservationIgnored private var remoteStreams: [String: DesktopStreamSource] = [:]
    private let urlKey = "desktopLibraryURL"
    private let tokenKey = "desktopLibraryToken"

    init() {
        let savedURL = defaults.string(forKey: urlKey) ?? ""
        let savedToken = defaults.string(forKey: tokenKey) ?? ""
        lastAddress = savedURL
        lastToken = savedToken
        guard let url = Self.normalize(savedURL), !savedToken.isEmpty else { return }
        baseURL = url
        token = savedToken
        configured = true
        if let payload = Self.readCache() {
            apply(payload, base: url, token: savedToken, persist: false)
        }
    }

    var downloadedCount: Int {
        downloadStatus.values.filter { $0 == .downloaded }.count
    }

    /// True while a Download All / Download Rest / album download batch is running.
    var isDownloadingCollection: Bool {
        collectionDownloads > 0
    }

    func isDownloaded(_ trackId: String) -> Bool {
        downloadStatus[trackId] == .downloaded
    }

    func isDownloading(_ trackId: String) -> Bool {
        downloadStatus[trackId] == .downloading
    }

    static func normalize(_ input: String) -> URL? {
        var text = input.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty else { return nil }
        if !text.contains("://") { text = "http://\(text)" }
        guard var components = URLComponents(string: text),
              let scheme = components.scheme?.lowercased(),
              scheme == "http" || scheme == "https",
              components.host != nil else { return nil }
        let trimmedPath = components.path.trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        components.path = trimmedPath.isEmpty ? "" : "/\(trimmedPath)"
        components.query = nil
        components.fragment = nil
        return components.url
    }

    static func endpoint(base: URL, path: String, token: String?) -> URL? {
        guard var components = URLComponents(url: base, resolvingAgainstBaseURL: false) else { return nil }
        let prefix = components.path.trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        let suffix = path.trimmingCharacters(in: CharacterSet(charactersIn: "/"))
        let joined = [prefix, suffix].filter { !$0.isEmpty }.joined(separator: "/")
        components.path = "/\(joined)"
        if let token { components.queryItems = [URLQueryItem(name: "token", value: token)] }
        return components.url
    }

    private static func cacheURL() -> URL {
        let directory = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask).first
            ?? FileManager.default.temporaryDirectory
        try? FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        return directory.appendingPathComponent("desktop-library.json")
    }

    private static func downloadsDirectory() -> URL {
        let base = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask).first
            ?? FileManager.default.temporaryDirectory
        let directory = base.appendingPathComponent("DesktopDownloads", isDirectory: true)
        if !FileManager.default.fileExists(atPath: directory.path) {
            try? FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            var values = URLResourceValues()
            values.isExcludedFromBackup = true
            var mutable = directory
            try? mutable.setResourceValues(values)
        }
        return directory
    }

    private static func downloadURL(trackId: String, format: String) -> URL {
        let safeFormat = format.lowercased().filter { $0.isLetter || $0.isNumber }
        return downloadsDirectory().appendingPathComponent("\(trackId).\(safeFormat.isEmpty ? "audio" : safeFormat)")
    }

    private static func readCache() -> DesktopLibraryPayload? {
        guard let data = try? Data(contentsOf: cacheURL()) else { return nil }
        return try? JSONDecoder().decode(DesktopLibraryPayload.self, from: data)
    }

    private static func message(for error: Error) -> String {
        if let localized = error as? LocalizedError, let description = localized.errorDescription {
            return description
        }
        if error is URLError {
            return String(localized: "Couldn't reach Monochrome Desktop. Make sure it's open on the same Wi-Fi network and sharing is on.")
        }
        if error is DecodingError {
            return String(localized: "Monochrome Desktop sent an unexpected response. Make sure both apps are up to date.")
        }
        return error.localizedDescription
    }

    func connect(address: String, code: String) async -> Bool {
        guard let base = Self.normalize(address) else {
            error = DesktopLibraryError.badAddress.localizedDescription
            return false
        }
        let trimmedCode = code.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        guard !trimmedCode.isEmpty else {
            error = DesktopLibraryError.missingCode.localizedDescription
            return false
        }
        loading = true
        error = nil
        defer { loading = false }
        do {
            let data = try await fetch(base: base, token: trimmedCode)
            let payload = try JSONDecoder().decode(DesktopLibraryPayload.self, from: data)
            let displayAddress = address.trimmingCharacters(in: .whitespacesAndNewlines)
            baseURL = base
            token = trimmedCode
            configured = true
            lastAddress = displayAddress
            lastToken = trimmedCode
            defaults.set(displayAddress, forKey: urlKey)
            defaults.set(trimmedCode, forKey: tokenKey)
            apply(payload, base: base, token: trimmedCode, persist: true, raw: data)
            return true
        } catch {
            self.error = Self.message(for: error)
            return false
        }
    }

    func refresh() async {
        guard configured, let base = baseURL, !loading else { return }
        loading = true
        error = nil
        defer { loading = false }
        do {
            let data = try await fetch(base: base, token: token)
            let payload = try JSONDecoder().decode(DesktopLibraryPayload.self, from: data)
            apply(payload, base: base, token: token, persist: true, raw: data)
        } catch {
            self.error = Self.message(for: error)
            loaded = true
        }
    }

    func refreshIfConfigured() async {
        guard configured else { return }
        await refresh()
    }

    func disconnect() {
        removeAllDownloads()
        defaults.removeObject(forKey: urlKey)
        defaults.removeObject(forKey: tokenKey)
        configured = false
        baseURL = nil
        token = ""
        name = ""
        tracks = []
        albums = []
        albumTracks = [:]
        loaded = false
        error = nil
        lastAddress = ""
        lastToken = ""
        formats = [:]
        remoteStreams = [:]
        downloadStatus = [:]
        DesktopStreams.shared.clear()
        try? FileManager.default.removeItem(at: Self.cacheURL())
    }

    func download(track: Track) async {
        guard configured, let base = baseURL, !token.isEmpty else { return }
        if isDownloaded(track.id) || isDownloading(track.id) { return }
        guard let source = formats[track.id],
              let url = Self.endpoint(base: base, path: "api/stream/\(track.id)", token: token) else { return }
        downloadStatus[track.id] = .downloading
        let destination = Self.downloadURL(trackId: track.id, format: source.format)
        do {
            let (temporary, response) = try await URLSession.shared.download(from: url)
            guard let http = response as? HTTPURLResponse, (200..<300).contains(http.statusCode) else {
                throw DesktopLibraryError.downloadFailed
            }
            try? FileManager.default.removeItem(at: destination)
            try FileManager.default.moveItem(at: temporary, to: destination)
            guard configured else {
                try? FileManager.default.removeItem(at: destination)
                downloadStatus[track.id] = nil
                return
            }
            DesktopStreams.shared.setLocal(trackId: track.id, url: destination, format: source.format, lossless: source.lossless)
            downloadStatus[track.id] = .downloaded
            if error == DesktopLibraryError.downloadFailed.localizedDescription { error = nil }
        } catch {
            downloadStatus[track.id] = nil
            self.error = Self.message(for: error)
        }
    }

    /// Downloads every track that isn't already downloaded or currently downloading.
    /// Used for both albums and the "Download All" / "Download Rest" library action.
    /// Runs up to three transfers at a time and keeps the screen awake until the batch ends.
    func downloadCollection(_ tracks: [Track], limit: Int = 3) async {
        let queue = tracks.filter { !isDownloaded($0.id) && !isDownloading($0.id) }
        guard !queue.isEmpty else { return }
        collectionDownloads += 1
        if collectionDownloads == 1 {
            UIApplication.shared.isIdleTimerDisabled = true
        }
        defer {
            collectionDownloads -= 1
            if collectionDownloads == 0 {
                UIApplication.shared.isIdleTimerDisabled = false
            }
        }
        await withTaskGroup(of: Void.self) { group in
            var iterator = queue.makeIterator()
            var running = 0
            let width = max(1, limit)
            while running < width, let track = iterator.next() {
                group.addTask { [weak self] in
                    _ = await self?.download(track: track)
                }
                running += 1
            }
            while await group.next() != nil {
                if let track = iterator.next() {
                    group.addTask { [weak self] in
                        _ = await self?.download(track: track)
                    }
                }
            }
        }
    }

    func downloadAlbum(_ tracks: [Track]) async {
        await downloadCollection(tracks)
    }

    func downloadLibrary(_ tracks: [Track]) async {
        await downloadCollection(tracks)
    }

    func removeDownload(trackId: String) {
        guard let source = formats[trackId] else { return }
        let file = Self.downloadURL(trackId: trackId, format: source.format)
        try? FileManager.default.removeItem(at: file)
        DesktopStreams.shared.removeLocal(trackId: trackId)
        downloadStatus[trackId] = nil
    }

    func removeAllDownloads() {
        let directory = Self.downloadsDirectory()
        if let files = try? FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil) {
            for file in files { try? FileManager.default.removeItem(at: file) }
        }
        DesktopStreams.shared.clearLocal()
        downloadStatus = [:]
    }

    private func fetch(base: URL, token: String) async throws -> Data {
        guard let url = Self.endpoint(base: base, path: "api/library", token: nil) else {
            throw DesktopLibraryError.badAddress
        }
        var request = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalAndRemoteCacheData, timeoutInterval: 20)
        request.setValue(token, forHTTPHeaderField: "X-Monochrome-Token")
        let (data, response) = try await URLSession.shared.data(for: request)
        guard let http = response as? HTTPURLResponse else { throw URLError(.badServerResponse) }
        switch http.statusCode {
        case 200..<300: return data
        case 401, 403: throw DesktopLibraryError.unauthorized
        case 503: throw DesktopLibraryError.notReady
        default: throw DesktopLibraryError.server(http.statusCode)
        }
    }

    private func apply(_ payload: DesktopLibraryPayload, base: URL, token: String, persist: Bool, raw: Data? = nil) {
        var albumCover: [String: String] = [:]
        for album in payload.albums {
            if let coverPath = album.coverUrl, let url = Self.endpoint(base: base, path: coverPath, token: token) {
                albumCover[album.id] = url.absoluteString
            }
        }

        var nextFormats: [String: (format: String, lossless: Bool)] = [:]
        var streams: [String: DesktopStreamSource] = [:]
        var mappedTracks: [Track] = []
        for item in payload.tracks {
            guard let streamURL = Self.endpoint(base: base, path: item.streamUrl, token: token) else { continue }
            let artists = (item.artists.isEmpty ? [String(localized: "Unknown artist")] : item.artists)
                .map { ArtistRef(id: "", name: $0) }
            let artwork: String? = {
                if let coverPath = item.coverUrl, let url = Self.endpoint(base: base, path: coverPath, token: token) {
                    return url.absoluteString
                }
                return albumCover[item.albumId]
            }()
            mappedTracks.append(Track(
                id: item.id,
                title: item.title,
                artists: artists,
                albumId: item.albumId,
                albumTitle: item.album,
                artwork: artwork,
                durationMs: item.durationMs,
                explicit: false,
                trackNumber: item.trackNumber > 0 ? item.trackNumber : nil,
                discNumber: item.discNumber > 0 ? item.discNumber : nil,
                playable: true,
                isrc: item.isrc,
                releaseDate: item.releaseDate
            ))
            streams[item.id] = (url: streamURL, format: item.format, lossless: item.lossless)
            nextFormats[item.id] = (format: item.format, lossless: item.lossless)
        }

        let byId = Dictionary(mappedTracks.map { ($0.id, $0) }, uniquingKeysWith: { first, _ in first })
        var mappedAlbums: [Album] = []
        var mappedAlbumTracks: [String: [Track]] = [:]
        for album in payload.albums {
            let list = album.trackIds.compactMap { byId[$0] }
            guard !list.isEmpty else { continue }
            let artist = album.artist.trimmingCharacters(in: .whitespacesAndNewlines)
            mappedAlbums.append(Album(
                id: album.id,
                title: album.title,
                artists: [ArtistRef(id: "", name: artist.isEmpty ? String(localized: "Unknown artist") : artist)],
                artwork: albumCover[album.id],
                releaseDate: album.releaseDate,
                type: "ALBUM",
                explicit: false,
                label: nil,
                trackCount: list.count
            ))
            mappedAlbumTracks[album.id] = list
        }

        formats = nextFormats
        remoteStreams = streams
        name = payload.name
        tracks = mappedTracks
        albums = mappedAlbums
        albumTracks = mappedAlbumTracks
        loaded = true
        refreshDownloads()
        if persist, let raw {
            try? raw.write(to: Self.cacheURL(), options: .atomic)
        }
    }

    private func refreshDownloads() {
        var nextStatus: [String: DesktopDownloadStatus] = [:]
        var local: [String: DesktopStreamSource] = [:]
        for track in tracks {
            guard let source = formats[track.id] else { continue }
            let file = Self.downloadURL(trackId: track.id, format: source.format)
            if FileManager.default.fileExists(atPath: file.path) {
                nextStatus[track.id] = .downloaded
                local[track.id] = (url: file, format: source.format, lossless: source.lossless)
            }
        }
        for (trackId, status) in downloadStatus where status == .downloading {
            nextStatus[trackId] = .downloading
        }
        downloadStatus = nextStatus
        DesktopStreams.shared.replace(remote: remoteStreams, local: local)
    }
}
