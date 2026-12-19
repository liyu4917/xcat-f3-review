"""Deep-space blue theme (QSS) + palette constants.

XCAT-Cross 专用配色: 蓝黑底 + 科技蓝主调, 与 V18 的绿色主题区分.
红/绿/黄状态色保持不变 (盈亏与连接状态语义不变).
"""
from __future__ import annotations

# palette
BG = "#080d18"          # deep blue-black
PANEL = "#0f1829"       # panel background
PANEL2 = "#16223a"      # alt panel
BORDER = "#243354"
TEXT = "#dbe6f5"
TEXT_DIM = "#7f90af"
GREEN = "#39d353"       # 状态色保持 (盈利/正常)
GREEN_DIM = "#1a7f37"
RED = "#f85149"         # 状态色保持 (亏损/异常)
YELLOW = "#d29922"      # 状态色保持 (警告)
GRAY = "#3a4b6b"
ACCENT = "#3b82f6"      # 科技蓝主调

QSS = f"""
* {{
    background-color: {PANEL};
    color: {TEXT};
    font-family: "Segoe UI", "Vazirmatn", "Tahoma";
    font-size: 12px;
}}
QMainWindow, QWidget#root {{ background-color: {BG}; }}
QLabel {{ background: transparent; }}
QLabel#title {{ font-size: 15px; font-weight: 700; }}
QLabel#chip {{
    background-color: {PANEL2};
    border: 1px solid {BORDER};
    border-radius: 10px;
    padding: 4px 12px;
}}
QLabel#chipGreen {{ background-color: rgba(57,211,83,0.12);
    border: 1px solid {GREEN_DIM}; color: {GREEN}; border-radius: 10px;
    padding: 4px 12px; }}
QLabel#chipRed {{ background-color: rgba(248,81,73,0.12);
    border: 1px solid {RED}; color: {RED}; border-radius: 10px;
    padding: 4px 12px; }}
QLabel#chipYellow {{ background-color: rgba(210,153,34,0.12);
    border: 1px solid {YELLOW}; color: {YELLOW}; border-radius: 10px;
    padding: 4px 12px; }}

QFrame#card {{
    background-color: {PANEL};
    border: 1px solid {BORDER};
    border-radius: 10px;
}}
QFrame#cardMaster {{
    background-color: {PANEL};
    border: 1px solid {ACCENT};
    border-radius: 10px;
}}

QPushButton {{
    background-color: {PANEL2};
    border: 1px solid {BORDER};
    border-radius: 6px;
    padding: 6px 14px;
}}
QPushButton:hover {{ border-color: {ACCENT}; }}
QPushButton:disabled {{ color: {TEXT_DIM}; border-color: {GRAY}; }}
QPushButton#danger {{
    background-color: rgba(248,81,73,0.15);
    border: 1px solid {RED};
    color: {RED};
    font-weight: 600;
}}
QPushButton#primary {{
    background-color: rgba(59,130,246,0.18);
    border: 1px solid {ACCENT};
    color: #7fb2ff;
    font-weight: 600;
}}
QPushButton#gold {{
    background-color: rgba(245,185,66,0.16);
    border: 1px solid #f5b942;
    color: #f5b942;
    font-weight: 700;
    padding: 6px 16px;
}}
QPushButton#gold:hover {{ background-color: rgba(245,185,66,0.28); }}
QPushButton#flat {{ border: none; background: transparent; color: {TEXT_DIM}; }}
QPushButton#flat:hover {{ color: {TEXT}; }}
QPushButton#cell {{ font-size: 11px; padding: 3px 5px;
    border: 1px solid {BORDER}; border-radius: 5px;
    background-color: {PANEL2}; color: {TEXT}; }}
QPushButton#cell:hover {{ border-color: {ACCENT}; }}
QPushButton#cellPrimary {{ font-size: 11px; padding: 3px 6px;
    border: 1px solid {ACCENT}; border-radius: 5px;
    background-color: rgba(59,130,246,0.18); color: #7fb2ff; }}
QPushButton#cellDanger {{ font-size: 11px; padding: 3px 5px;
    border: none; background: transparent; color: {RED}; }}

QTableWidget {{
    background-color: {PANEL};
    alternate-background-color: {PANEL2};
    gridline-color: {BORDER};
    border: 1px solid {BORDER};
    border-radius: 8px;
    selection-background-color: #1e3a63;
}}
QHeaderView::section {{
    background-color: {PANEL2};
    color: {TEXT_DIM};
    border: none;
    border-bottom: 1px solid {BORDER};
    padding: 6px 8px;
    font-weight: 600;
}}
QTableWidget::item {{ padding: 3px 6px; }}

QListWidget {{
    background-color: {PANEL};
    border: 1px solid {BORDER};
    border-radius: 8px;
}}
QListWidget::item {{ padding: 3px 8px; border-bottom: 1px solid {BORDER}; }}

QLineEdit, QSpinBox, QDoubleSpinBox, QComboBox {{
    background-color: {BG};
    border: 1px solid {BORDER};
    border-radius: 6px;
    padding: 5px 8px;
}}
QLineEdit:focus, QSpinBox:focus, QDoubleSpinBox:focus, QComboBox:focus {{
    border-color: {ACCENT};
}}
QComboBox QAbstractItemView {{
    background-color: {PANEL2};
    border: 1px solid {BORDER};
    selection-background-color: #1e3a63;
}}
QCheckBox {{ background: transparent; spacing: 6px; }}
QCheckBox::indicator {{
    width: 15px; height: 15px;
    border: 1px solid {BORDER}; border-radius: 4px;
    background: {BG};
}}
QCheckBox::indicator:checked {{ background: {ACCENT}; border-color: {ACCENT}; }}

QGroupBox {{
    border: 1px solid {BORDER};
    border-radius: 8px;
    margin-top: 10px;
    padding: 8px;
    font-weight: 600;
}}
QGroupBox::title {{ subcontrol-origin: margin; padding: 0 6px; color: {TEXT_DIM}; }}

QScrollBar:vertical {{
    background: {BG}; width: 9px; border: none;
}}
QScrollBar::handle:vertical {{
    background: {GRAY}; border-radius: 4px; min-height: 30px;
}}
QScrollBar::handle:vertical:hover {{ background: {ACCENT}; }}
QScrollBar::add-line, QScrollBar::sub-line {{ height: 0; }}
QScrollBar:horizontal {{ background: {BG}; height: 9px; border: none; }}
QScrollBar::handle:horizontal {{
    background: {GRAY}; border-radius: 4px; min-width: 30px;
}}

QDialog {{ background-color: {PANEL}; }}
QTabWidget::pane {{ border: 1px solid {BORDER}; border-radius: 6px; }}
QTabBar::tab {{
    background: {PANEL2}; padding: 6px 16px;
    border-top-right-radius: 6px; border-top-left-radius: 6px;
}}
QTabBar::tab:selected {{ color: #7fb2ff; border-bottom: 2px solid {ACCENT}; }}
"""


def pl_color(v: float) -> str:
    if v > 0:
        return GREEN
    if v < 0:
        return RED
    return TEXT_DIM
