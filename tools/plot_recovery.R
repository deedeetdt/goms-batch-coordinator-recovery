# R's base graphics are sufficient. Input is written by experiments/run.py summary.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 2L) stop("usage: Rscript tools/plot_recovery.R summary.csv recovery.png")
d <- read.csv(args[1], stringsAsFactors = FALSE)
m <- subset(d, suite == "main" & fault == "coord")
raft <- subset(m, mode == "C")
stopifnot(nrow(raft) == 1, nrow(subset(m, mode == "A")) == 5, nrow(subset(m, mode == "B")) == 5)
png(args[2], width = 1100, height = 690, res = 128)
par(mar = c(4.6,5.2,3.9,1.4), las = 1, family = "sans")
delays <- c(0.5,2,5,15,30)
y <- c(m$fault_to_result_ms_min, m$fault_to_result_ms_max) / 1000
plot(1:5, rep(1, 5), type="n", log="y", xlim=c(.78,5.22), ylim=c(min(y,na.rm=TRUE)*.82,max(y,na.rm=TRUE)*1.18), axes=FALSE, xlab="Configured A/B restart delay (seconds)", ylab="Fault to valid result (seconds, log scale)")
axis(1, at=1:5, labels=delays)
ticks <- c(.2,.3,.5,.7,1,2,3,5,10,15,20,30,40)
axis(2, at=ticks, labels=ticks)
abline(h=ticks, col="#eeeeee")
polygon(c(.78,5.22,5.22,.78), c(raft$fault_to_result_ms_min,raft$fault_to_result_ms_min,raft$fault_to_result_ms_max,raft$fault_to_result_ms_max)/1000, border=NA, col="#dbede7")
abline(h=raft$fault_to_result_ms_median/1000,col="#186748",lwd=2,lty=2)
for (mode in c("A","B")) {
 cell <- m[m$mode == mode,]; cell <- cell[match(delays,cell$delay_s),]
 x <- 1:5 + if (mode == "A") -.05 else .05
 col <- if (mode == "A") "#934019" else "#205b99"
 segments(x,cell$fault_to_result_ms_min/1000,x,cell$fault_to_result_ms_max/1000,col=col,lwd=2)
 lines(x,cell$fault_to_result_ms_median/1000,col=col,lwd=1.6)
 points(x,cell$fault_to_result_ms_median/1000,pch=if(mode=="A") 17 else 16,col=col)
}
title("Coordinator crash recovery", adj=0)
mtext("Points show medians. Bars and the Raft band show the observed ranges.",side=3,adj=0,line=.3,cex=.8)
legend("topleft",c("A   Fresh rerun","B   WAL restart","C   Raft failover (one comparator)"), col=c("#934019","#205b99","#186748"), pch=c(17,16,NA),lty=c(1,1,2), bty="n", cex=.85)
dev.off()
