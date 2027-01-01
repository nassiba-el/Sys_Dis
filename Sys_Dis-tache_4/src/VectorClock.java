import java.util.Arrays;

public class VectorClock {
    private final int[] clock;
    private final int myIndex;

    public VectorClock(int size, int myIndex){
        this.clock = new int[size];
        this.myIndex = myIndex;
    }

    public synchronized int[] tick(){
        clock[myIndex]++;
        return clock.clone();
    }
    public synchronized void merge(int[] other){
        if(other.length != clock.length){
            System.err.println("taille de vecteur inattendue:" + Arrays.toString(other));
            return;
        }
        for (int i =0; i<clock.length;i++){
            clock[i] = Math.max(clock[i], other[i]);
        }
    }

    public synchronized int[] snapshot(){
        return clock.clone();
    }

    @Override
    public synchronized String toString(){
        return Arrays.toString(clock);
    }
}
