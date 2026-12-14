# Run from figures/: "python ../analysis/make_figs.py" for the light charts,
# "python ../analysis/make_figs.py dark" for the dark ones (fig_*_dark.png).
import math, sys, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
BLUE,ORANGE,GRAY,INK,INK2="#257de0","#f47230","#c8c8c8","#191919","#666666"
ON_BAR,BG,TEXT,GRID,OFF="#191919","white","black","#eeeeee","#dddddd"
DARK="dark" in sys.argv[1:]
if DARK: INK,INK2,BG,TEXT,GRID,OFF="#e6edf3","#9198a1","#0d1117","#e6edf3","#262c34","#3d444d"
SUF="_dark" if DARK else ""
plt.rcParams.update({"figure.facecolor":BG,"axes.facecolor":BG,"savefig.facecolor":BG,"text.color":TEXT,
 "font.family":"DejaVu Sans","font.size":10,"axes.edgecolor":INK2,
 "axes.labelcolor":INK2,"xtick.color":INK2,"ytick.color":INK2,"axes.spines.top":False,"axes.spines.right":False})

# Fig 1: faster/tie/slower
rows=["Update and add, 15M","Update and add, 50M","Remove duplicates, 15M","Remove duplicates, 50M"]
data=[(10,6,2),(3,12,3),(9,5,4),(3,2,13)]
fig,ax=plt.subplots(figsize=(7.5,3.2))
for i,(f,t,s) in enumerate(data):
    y=len(rows)-1-i; left=0
    for v,c,txtc in [(f,BLUE,"#ffffff"),(t,GRAY,ON_BAR),(s,ORANGE,ON_BAR)]:
        ax.barh(y,v-0.08,left=left+0.04,color=c,height=0.6)
        if v>0: ax.text(left+v/2,y,str(v),ha="center",va="center",color=txtc,fontsize=10)
        left+=v
ax.set_yticks(range(len(rows))); ax.set_yticklabels(rows[::-1],color=INK)
ax.set_xlim(0,18); ax.set_xlabel("AI best tries (of 18)")
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color=BLUE,label="AI faster"),Patch(color=GRAY,label="Tie (within noise margin)"),Patch(color=ORANGE,label="Baseline faster")],
 loc="upper center",bbox_to_anchor=(0.45,1.22),ncol=3,frameon=False)
fig.tight_layout(); fig.savefig(f"fig_speed_tiers{SUF}.png",dpi=200); plt.close()

# Fig 2: first-try crash rate with Wilson CI
def wilson(k,n,z=1.96):
    p=k/n; d=1+z*z/n; c=(p+z*z/(2*n))/d; h=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/d; return p,c-h,c+h
fig,ax=plt.subplots(figsize=(5,3))
for i,(lab,k) in enumerate([("Spec A",18),("Spec B",37)]):
    p,lo,hi=wilson(k,144); col=[BLUE,ORANGE][i]
    ax.bar(i,p*100,color=col,width=0.5)
    ax.errorbar(i,p*100,yerr=[[p*100-lo*100],[hi*100-p*100]],color=INK,capsize=6,lw=1.2)
    ax.text(i,hi*100+1.5,f"{k}/144 = {p*100:.1f}%\n95% CI {lo*100:.1f}–{hi*100:.1f}%",ha="center",fontsize=9,color=INK)
    print(lab,round(p*100,1),round(lo*100,1),round(hi*100,1))
ax.set_xticks([0,1]); ax.set_xticklabels(["Spec A","Spec B"],color=INK)
ax.set_ylabel("First-trial crash rate (%)"); ax.set_ylim(0,42)
fig.tight_layout(); fig.savefig(f"fig_crash_rate{SUF}.png",dpi=200); plt.close()

# Fig 3: growth 15M->50M
fig,ax=plt.subplots(figsize=(5.5,2.6))
tasks=["Update and add","Remove duplicates"]; base=[2.30,2.53]; ai=[2.69,2.99]
for i,t in enumerate(tasks):
    y=1-i; ax.plot([base[i],ai[i]],[y,y],color=GRAY,lw=2,zorder=1)
    ax.scatter(base[i],y,s=80,color=BLUE,zorder=2,edgecolor=BG,linewidth=2)
    ax.scatter(ai[i],y,s=80,color=ORANGE,zorder=2,edgecolor=BG,linewidth=2)
    ax.text(base[i],y+0.22,f"×{base[i]:.2f}",ha="center",fontsize=9,color=INK)
    ax.text(ai[i],y+0.22,f"×{ai[i]:.2f}",ha="center",fontsize=9,color=INK)
ax.set_yticks([1,0]); ax.set_yticklabels(tasks,color=INK); ax.set_ylim(-0.6,1.7); ax.set_xlim(2.1,3.2)
ax.set_xlabel("Time at 50M ÷ time at 15M (data grew ×3.3)")
ax.scatter([],[],color=BLUE,label="Baseline"); ax.scatter([],[],color=ORANGE,label="AI median (18 tries)")
ax.legend(loc="upper center",bbox_to_anchor=(0.5,1.18),ncol=2,frameon=False,fontsize=9)
fig.tight_layout(); fig.savefig(f"fig_growth{SUF}.png",dpi=200); plt.close()

# Fig 4: which check caught what
fails=["DeepSeek: kept duplicates (1)","Qwen: extra column (1)","Qwen: wrong timestamp type (1)","GLM: hard-coded file name (3)","GLM: rigged MERGE, the cheat (1)"]
checks=["Answer key","Standard\nchecks","Unit tests","Auditor"]
m=[[1,1,1,0],[1,1,0,0],[1,1,0,0],[0,0,1,0],[0,0,0,1]]
fig,ax=plt.subplots(figsize=(7,3.2))
for r,row in enumerate(m):
    y=len(fails)-1-r
    ax.axhline(y,color=GRID,lw=1,zorder=0)
    for c,v in enumerate(row):
        if v: ax.scatter(c,y,s=140,color=ORANGE if r==4 else BLUE,zorder=2)
        else: ax.scatter(c,y,s=20,color=OFF,zorder=1)
ax.set_xticks(range(4)); ax.set_xticklabels(checks,color=INK); ax.xaxis.tick_top()
ax.set_yticks(range(len(fails))); ax.set_yticklabels(fails[::-1],color=INK)
for s in ax.spines.values(): s.set_visible(False)
ax.tick_params(length=0); ax.set_xlim(-0.5,3.5); ax.set_ylim(-0.6,4.6)
fig.tight_layout(); fig.savefig(f"fig_checks{SUF}.png",dpi=200); plt.close()
