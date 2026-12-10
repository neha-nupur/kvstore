/** @type {import('tailwindcss').Config} */
export default {
  darkMode: 'class',
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        enterprise: {
          bg: '#0B1220',
          surface: '#101828',
          border: '#1E293B',
          primary: '#3978F6',
          cyan: '#22D3EE',
          violet: '#8B5CF6',
          success: '#16A34A',
          warning: '#F59E0B',
          error: '#EF4444',
        },
      },
    },
  },
  plugins: [],
}
