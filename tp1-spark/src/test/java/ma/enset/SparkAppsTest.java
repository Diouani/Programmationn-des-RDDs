package ma.enset;

import org.junit.Test;
import static org.junit.Assert.*;

public class SparkAppsTest {
    
    @Test
    public void testProjectStructure() {
        // Test basique pour vérifier que les classes existent
        assertNotNull("App1 class should exist", App1.class);
        assertNotNull("App2 class should exist", App2.class);
        assertNotNull("App3 class should exist", App3.class);
        assertNotNull("App4 class should exist", App4.class);
    }
    
    @Test
    public void testDataFiles() {
        // Vérifier que les fichiers de données existent
        java.io.File ventesFile = new java.io.File("ventes.txt");
        java.io.File wordsFile = new java.io.File("words.txt");
        
        assertTrue("ventes.txt should exist", ventesFile.exists());
        assertTrue("words.txt should exist", wordsFile.exists());
    }
}