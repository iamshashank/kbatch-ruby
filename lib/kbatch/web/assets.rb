# frozen_string_literal: true

require "cgi"
require "oj"

module KBatch
  class Web
    # Serves the built React console (frontend/ -> lib/kbatch/web/public).
    module Assets
      PUBLIC_DIR = File.expand_path("public", __dir__).freeze

      CONTENT_TYPES = {
        ".html" => "text/html; charset=utf-8",
        ".js" => "application/javascript; charset=utf-8",
        ".css" => "text/css; charset=utf-8",
        ".svg" => "image/svg+xml",
        ".json" => "application/json",
        ".png" => "image/png",
        ".ico" => "image/x-icon",
        ".woff" => "font/woff",
        ".woff2" => "font/woff2",
        ".map" => "application/json"
      }.freeze

      SECURITY_HEADERS = {
        "x-frame-options" => "DENY",
        "x-content-type-options" => "nosniff",
        "referrer-policy" => "same-origin"
      }.freeze

      FAVICON = "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='8' fill='%231a73e8'/%3E%3Cpath d='M9 8h4v7l6-7h5l-7 8 7 8h-5l-6-7v7H9z' fill='white'/%3E%3C/svg%3E"

      module_function

      def built?
        File.file?(File.join(PUBLIC_DIR, "index.html"))
      end

      def serve_file(path_info)
        rel = path_info.sub(%r{\A/}, "")
        return nil if rel.empty? || rel.include?("..")

        full = File.expand_path(rel, PUBLIC_DIR)
        return nil unless full.start_with?("#{PUBLIC_DIR}/") && File.file?(full)

        ext = File.extname(full)
        body = File.binread(full)
        cache = ext == ".html" ? "no-store" : "public, max-age=31536000, immutable"
        [200, SECURITY_HEADERS.merge("content-type" => CONTENT_TYPES[ext] || "application/octet-stream",
                                     "cache-control" => cache, "content-length" => body.bytesize.to_s), [body]]
      end

      # The SPA shell, with the mount path injected so client routes and /api calls work under any
      # Rails mount point (e.g. /admin/kbatch).
      def spa_shell(script_name:)
        headers = SECURITY_HEADERS.merge("content-type" => "text/html; charset=utf-8", "cache-control" => "no-store")
        unless built?
          body = <<~HTML
            <!DOCTYPE html>
            <html lang="en"><head><meta charset="utf-8"><title>KBatch Console</title></head>
            <body style="font-family:Roboto,Arial,sans-serif;padding:40px">
              <h1>KBatch Console UI not built</h1>
              <p>Run <code>cd frontend &amp;&amp; npm ci &amp;&amp; npm run build</code> in the kbatch-ruby source tree.</p>
            </body></html>
          HTML
          return [200, headers, [body]]
        end

        mount = script_name.to_s.chomp("/")
        base = "#{mount}/"
        boot = <<~HTML.rstrip
          <script>window.__KB_MOUNT__=#{Oj.dump(mount, mode: :compat)};window.__KB_VERSION__=#{Oj.dump(KBatch::VERSION, mode: :compat)};</script>
          <base href="#{CGI.escapeHTML(base)}">
          <link rel="icon" type="image/svg+xml" href="#{FAVICON}">
        HTML
        html = File.read(File.join(PUBLIC_DIR, "index.html"))
        html = html.include?("<head>") ? html.sub("<head>", "<head>\n#{boot}") : "#{boot}#{html}"
        [200, headers, [html]]
      end
    end
  end
end
