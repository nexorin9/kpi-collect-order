import React from 'react';
import { BrowserRouter, Link, Navigate, Route, Routes } from 'react-router-dom';

import { Promote } from './pages/Promote';
import { TrialDetail } from './pages/TrialDetail';
import { TrialList } from './pages/TrialList';

// App is the top-level shell.  It owns the global navigation bar and
// the React Router routes for TrialList / TrialDetail / Promote.
export const App: React.FC = () => (
  <BrowserRouter>
    <Layout>
      <Routes>
        <Route path="/" element={<Navigate to="/trials" replace />} />
        <Route path="/trials" element={<TrialList />} />
        <Route path="/trials/:trialId" element={<TrialDetail />} />
        <Route path="/trials/:trialId/promote" element={<Promote />} />
        <Route path="*" element={<NotFound />} />
      </Routes>
    </Layout>
  </BrowserRouter>
);

const Layout: React.FC<{ children: React.ReactNode }> = ({ children }) => (
  <div style={{ minHeight: '100vh', background: '#f8fafc' }}>
    <nav
      data-testid="app-nav"
      style={{
        background: '#0f172a',
        color: '#f8fafc',
        padding: '12px 24px',
        display: 'flex',
        gap: 16,
        alignItems: 'center',
      }}
    >
      <strong style={{ fontSize: 16 }}>绩效月结到数编排助手</strong>
      <Link to="/trials" style={{ color: '#cbd5e1' }}>
        试验列表
      </Link>
    </nav>
    <main>{children}</main>
  </div>
);

const NotFound: React.FC = () => (
  <section style={{ padding: 24 }}>
    <h1>页面不存在</h1>
    <p>
      <Link to="/trials">返回试验列表</Link>
    </p>
  </section>
);
