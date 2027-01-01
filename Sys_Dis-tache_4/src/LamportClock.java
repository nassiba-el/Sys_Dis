public class LamportClock {
    
    private int clock=0;
    public synchronized int tick(){
        return ++clock;
    } 

    public synchronized int update(int received){
        clock = Math.max(clock, received )+1;
        return clock;
    }

    public synchronized int get(){
        return clock;
    }
}
