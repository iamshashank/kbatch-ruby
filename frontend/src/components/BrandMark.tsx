/** KBatch mark: a stack of batched job bars flowing out of a stream. */
export function BrandMark({ size = 32 }: { size?: number }) {
  return (
    <svg xmlns="http://www.w3.org/2000/svg" width={size} height={size} viewBox="0 0 32 32" fill="none" aria-hidden focusable="false">
      <defs>
        <linearGradient id="kbatch-bg" x1="0" y1="0" x2="32" y2="32" gradientUnits="userSpaceOnUse">
          <stop offset="0" stopColor="#1a73e8" />
          <stop offset="1" stopColor="#174ea6" />
        </linearGradient>
      </defs>
      <rect width="32" height="32" rx="8" fill="url(#kbatch-bg)" />
      <path d="M7 9.5h3.2v5.1l4.6-5.1h4l-5.3 5.7 5.6 6.3h-4.1l-4.8-5.5v5.5H7z" fill="#fff" />
      <rect x="20.5" y="9.5" width="4.5" height="2.6" rx="1.3" fill="#fff" opacity="0.65" />
      <rect x="20.5" y="14.7" width="4.5" height="2.6" rx="1.3" fill="#fff" opacity="0.85" />
      <rect x="20.5" y="19.9" width="4.5" height="2.6" rx="1.3" fill="#fff" />
    </svg>
  )
}
